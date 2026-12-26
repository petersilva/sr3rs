//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use eframe::egui;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

const SHOW_STORAGE_POSITION_KEY: &str = "__sr4p_ui_show_storage";
const GRAPH_VIEW_OFFSET_KEY: &str = "__sr4p_ui_graph_view_offset";
const GRAPH_VIEW_ZOOM_KEY: &str = "__sr4p_ui_graph_view_zoom";
const HIERARCHICAL_LAYOUT_VERSION_KEY: &str = "__sr4p_ui_hierarchical_layout_version";
const HIERARCHICAL_LAYOUT_VERSION: f32 = 5.0;
const STATUS_REFRESH_INTERVAL_KEY: &str = "__sr4p_ui_status_refresh_interval_secs";
const DEFAULT_STATUS_REFRESH_INTERVAL_SECS: u32 = 5;
const STATUS_REFRESH_INTERVAL_CHOICES: [u32; 7] = [0, 2, 5, 10, 15, 30, 60];

#[derive(Clone, Serialize, Deserialize)]
pub struct ConfigInfo {
    pub name: String,
    pub component: String,
    #[serde(default)]
    pub group_path: String,
    #[serde(default)]
    pub publisher_links: Vec<ExchangeLink>,
    #[serde(default)]
    pub subscription_links: Vec<ExchangeLink>,
    pub file_path: String,
    #[serde(default)]
    pub broker_id: Option<String>,
    #[serde(default)]
    pub post_broker_id: Option<String>,
    /// Hosts configured as the admin and/or feeder broker for this configuration.
    #[serde(default)]
    pub reference_broker_hosts: Vec<String>,
    /// The resolved `topicPrefix` used by the configuration's `broker`.
    #[serde(default)]
    pub broker_topic_prefix: String,
    #[serde(default)]
    pub post_base_url: Option<String>,
    /// Local output directory configured with `directory`.
    #[serde(default)]
    pub directory: Option<String>,
    /// Local input directories configured with `path`.
    #[serde(default)]
    pub paths: Vec<String>,
    /// Path replacements (`pattern,replacement`) configured on the flow.
    #[serde(default)]
    pub path_replacements: Vec<String>,
    /// Explicit `post_baseDir`, used as a read location by post/cpost/watch.
    #[serde(default)]
    pub post_base_dir: Option<String>,
    #[serde(default = "default_file_protocol")]
    pub read_protocol: String,
    #[serde(default = "default_file_protocol")]
    pub write_protocol: String,
    pub state: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExchangeLink {
    pub exchange: String,
    pub topic: String,
    /// Resolved broker for this particular publisher or subscription binding.
    #[serde(default)]
    pub broker_id: Option<String>,
}

pub struct Node {
    pub info: ConfigInfo,
    pub pos: egui::Pos2,
    pub color: egui::Color32,
}

pub struct Edge {
    pub start: GraphEndpoint,
    pub end: GraphEndpoint,
    pub exchange: String,
    pub label: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GraphEndpoint {
    Config(usize),
    Exchange(usize),
    Broker(usize),
}

pub struct ExchangeNode {
    pub name: String,
    pub pos: egui::Pos2,
    pub external_broker: bool,
}

pub struct BrokerNode {
    pub host: String,
    pub pos: egui::Pos2,
}

pub struct StorageNode {
    pub path: String,
    pub pos: egui::Pos2,
    pub readers: Vec<StorageLink>,
    pub writers: Vec<StorageLink>,
}

pub struct StorageLink {
    pub config_idx: usize,
    pub protocol: String,
    pub inferred: bool,
}

fn default_file_protocol() -> String {
    "file:".to_string()
}

fn config_status_key(group_path: &str, component: &str, name: &str) -> String {
    if group_path.is_empty() {
        format!("{}/{}", component, name)
    } else {
        format!("{}/{}/{}", group_path, component, name)
    }
}

fn config_state_color(state: &str) -> egui::Color32 {
    if state.contains("(ERR)") {
        return egui::Color32::from_rgb(200, 100, 100);
    }

    match state.trim() {
        "run" | "running" | "fore" | "stby" | "standby" => egui::Color32::from_rgb(100, 200, 100),
        "wVip" | "waitVip" => egui::Color32::from_rgb(150, 255, 150),
        "stop" | "stopped" | "disabled" => egui::Color32::from_rgb(100, 100, 200),
        "part" | "partial" | "inte" | "intermediate" | "retr" | "retry" | "lag" => egui::Color32::from_rgb(200, 200, 100),
        "crashed" | "down" | "hung" | "missing" => egui::Color32::from_rgb(200, 100, 100),
        "new" | "idle" => egui::Color32::LIGHT_GRAY,
        _ => egui::Color32::LIGHT_GRAY,
    }
}

fn draw_status_legend(painter: &egui::Painter, graph_rect: egui::Rect, text_color: egui::Color32, visuals: &egui::Visuals) {
    let panel_width = 280.0_f32.min((graph_rect.width() - 16.0).max(0.0));
    if panel_width < 180.0 {
        return;
    }

    let panel_rect = egui::Rect::from_min_size(
        egui::pos2(graph_rect.right() - panel_width - 8.0, graph_rect.top() + 8.0),
        egui::vec2(panel_width, 160.0),
    );
    painter.rect_filled(panel_rect, egui::Rounding::same(5.0), visuals.window_fill());
    painter.rect_stroke(panel_rect, egui::Rounding::same(5.0), visuals.window_stroke());
    painter.text(
        panel_rect.left_top() + egui::vec2(8.0, 7.0),
        egui::Align2::LEFT_TOP,
        "State colours",
        egui::FontId::proportional(12.0),
        text_color,
    );

    let entries = [
        ("run / running / fore / stby", "run"),
        ("wVip / waitVip", "wVip"),
        ("stop / stopped / disabled", "stop"),
        ("part / partial / inte / retr / lag", "inte"),
        ("crashed / down / hung / missing / (ERR)", "hung"),
        ("new / idle / other", "new"),
    ];
    let chip_width = panel_width - 16.0;
    for (row, (label, state)) in entries.iter().enumerate() {
        let chip_rect = egui::Rect::from_min_size(
            egui::pos2(panel_rect.left() + 8.0, panel_rect.top() + 25.0 + row as f32 * 21.0),
            egui::vec2(chip_width, 18.0),
        );
        painter.rect_filled(chip_rect, egui::Rounding::same(3.0), config_state_color(state));
        painter.rect_stroke(
            chip_rect,
            egui::Rounding::same(3.0),
            egui::Stroke::new(0.5_f32, visuals.window_stroke().color),
        );
        painter.text(
            chip_rect.center(),
            egui::Align2::CENTER_CENTER,
            *label,
            egui::FontId::proportional(10.0),
            egui::Color32::BLACK,
        );
    }
}

#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
pub trait IoBackend {
    async fn load_configs(&self) -> Vec<ConfigInfo>;
    async fn read_file(&self, path: &str) -> Result<String, String>;
    async fn write_file(&self, path: &str, content: &str) -> Result<(), String>;
    async fn load_positions(&self) -> HashMap<String, (f32, f32)>;
    async fn save_positions(&self, positions: HashMap<String, (f32, f32)>) -> Result<(), String>;
    async fn execute_action(&self, action: &str, target: &str) -> Result<String, String>;

    fn log_file_path(&self, group_path: &str, component: &str, name: &str, instance: u32) -> String {
        crate::config::paths::get_grouped_log_filename(None, group_path, component, Some(name), instance)
            .to_string_lossy()
            .into_owned()
    }
}

fn config_info_from_config(
    config: &crate::Config,
    config_file: &str,
    component: &str,
    state: String,
    remote_storage_namespace: Option<&str>,
) -> ConfigInfo {
    let normalize_storage_path = |path: &std::path::Path| {
        let value = path.to_string_lossy();
        if let Some(namespace) = remote_storage_namespace {
            qualify_remote_storage_path(namespace, &value)
        } else {
            normalize_storage_path(&value)
        }
    };

    ConfigInfo {
        name: config.configname.clone().unwrap_or_else(|| "unknown".to_string()),
        component: component.to_string(),
        group_path: config.group_path.clone(),
        publisher_links: config
            .publishers
            .iter()
            .flat_map(|publisher| {
                let topic = publisher.topic_prefix.join(".");
                let broker_id = publisher
                    .broker
                    .as_ref()
                    .and_then(|broker| broker_identity_from_url(&broker.url));
                publisher
                    .exchange
                    .iter()
                    .filter(|exchange| !exchange.is_empty())
                    .map(move |exchange| ExchangeLink {
                        exchange: exchange.clone(),
                        topic: topic.clone(),
                        broker_id: broker_id.clone(),
                    })
            })
            .collect(),
        subscription_links: config
            .subscriptions
            .iter()
            .flat_map(|subscription| {
                let broker_id = subscription
                    .broker
                    .as_ref()
                    .and_then(|broker| broker_identity_from_url(&broker.url));
                subscription.bindings.iter().map(move |binding| (binding, broker_id.clone()))
            })
            .filter_map(|binding| {
                let (binding, broker_id) = binding;
                binding
                    .exchange
                    .as_ref()
                    .filter(|exchange| !exchange.is_empty())
                    .map(|exchange| ExchangeLink {
                        exchange: exchange.clone(),
                        topic: binding.topic.clone(),
                        broker_id,
                    })
            })
            .collect(),
        file_path: config_file.to_string(),
        broker_id: config.broker.as_ref().map(broker_identity),
        post_broker_id: config.post_broker.as_ref().map(broker_identity),
        reference_broker_hosts: config
            .admin
            .iter()
            .chain(config.feeder.iter())
            .filter_map(|broker| broker.url.host_str())
            .map(str::to_ascii_lowercase)
            .collect(),
        broker_topic_prefix: config.topic_prefix.join("."),
        post_base_url: config.post_base_url.clone(),
        directory: config.directory_configured.then(|| normalize_storage_path(&config.directory)),
        paths: config.path.iter().map(|path| normalize_storage_path(path)).collect(),
        path_replacements: config.options.get("pathReplace").cloned().into_iter().collect(),
        post_base_dir: config
            .post_base_dir_configured
            .then(|| config.post_base_dir.as_ref())
            .flatten()
            .map(|path| normalize_storage_path(path)),
        read_protocol: storage_protocol_label(config.poll_url.as_deref().map(|url| ("pollUrl", url))),
        // post_baseUrl is an advertised content URL, not a storage transport.
        write_protocol: storage_protocol_label(config.send_to.as_deref().map(|url| ("sendTo", url))),
        state,
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub struct NativeBackend;

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl IoBackend for NativeBackend {
    async fn load_configs(&self) -> Vec<ConfigInfo> {
        let configs = crate::config::resolve_patterns(vec![], "subscribe");
        let mut results = Vec::new();
        for config_file in configs {
            let component = crate::config::detect_component(&config_file);
            let mut config = crate::Config::new();
            config.apply_component_defaults(&component);
            if config.load(&config_file).is_ok() && config.finalize().is_ok() {
                results.push(config_info_from_config(
                    &config,
                    &config_file,
                    &component,
                    crate::runtime_state::get_state(&config_file),
                    None,
                ));
            }
        }
        results
    }

    async fn read_file(&self, path: &str) -> Result<String, String> {
        std::fs::read_to_string(path).map_err(|e| e.to_string())
    }

    async fn write_file(&self, path: &str, content: &str) -> Result<(), String> {
        std::fs::write(path, content).map_err(|e| e.to_string())
    }

    async fn load_positions(&self) -> HashMap<String, (f32, f32)> {
        let path = crate::config::paths::get_user_config_dir()
            .join("ui")
            .join("node_positions.json");
        if let Ok(data) = std::fs::read_to_string(&path) {
            serde_json::from_str(&data).unwrap_or_default()
        } else {
            HashMap::new()
        }
    }

    async fn save_positions(&self, positions: HashMap<String, (f32, f32)>) -> Result<(), String> {
        let dir = crate::config::paths::get_user_config_dir().join("ui");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let path = dir.join("node_positions.json");
        let data = serde_json::to_string_pretty(&positions).map_err(|e| e.to_string())?;
        std::fs::write(path, data).map_err(|e| e.to_string())
    }

    async fn execute_action(&self, action: &str, target: &str) -> Result<String, String> {
        let current_exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let sr4p_exe = current_exe.with_file_name("sr4p");

        let mut cmd = std::process::Command::new(if sr4p_exe.exists() { sr4p_exe } else { current_exe });
        if let Some(overridden) = crate::config::paths::get_config_dir_override() {
            cmd.arg("--configDir").arg(overridden);
        }
        cmd.arg(action).arg(target);

        let output = cmd.output().map_err(|e| e.to_string())?;

        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).into_owned())
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub struct Sr3Backend {
    config_dir: std::path::PathBuf,
    config_home: std::path::PathBuf,
    app_name: String,
}

#[cfg(not(target_arch = "wasm32"))]
impl Sr3Backend {
    pub fn new(config_dir: std::path::PathBuf) -> Self {
        let app_name = config_dir
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .unwrap_or("sr3")
            .to_string();
        let config_home = config_dir
            .parent()
            .map(std::path::Path::to_path_buf)
            .unwrap_or_else(|| config_dir.clone());
        Self {
            config_dir,
            config_home,
            app_name,
        }
    }

    fn cache_dir(&self) -> std::path::PathBuf {
        let cache_home = std::env::var_os("XDG_CACHE_HOME")
            .map(std::path::PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(std::path::PathBuf::from)
                    .map(|home| home.join(".cache"))
            })
            .unwrap_or_else(|| std::path::PathBuf::from(".cache"));
        cache_home.join(&self.app_name)
    }

    fn command(&self) -> std::process::Command {
        let mut command = std::process::Command::new("sr3");
        command
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("SR_DEV_APPNAME", &self.app_name);
        command
    }

    fn run_sr3(&self, args: &[&str]) -> Result<String, String> {
        let output = self
            .command()
            .args(args)
            .output()
            .map_err(|error| format!("Failed to run Python sr3: {}", error))?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
            Err(if stderr.is_empty() {
                format!("sr3 exited with {}", output.status)
            } else {
                stderr
            })
        }
    }

    fn python_states(&self) -> Result<HashMap<String, String>, String> {
        let output = self.run_sr3(&["dump"])?;
        parse_python_dump_states(&output)
    }

    fn selector_for_path(&self, target: &str) -> String {
        let path = std::path::Path::new(target);
        if path.is_absolute() || path.extension().is_some() {
            if let (Some(component), Some(name)) = (
                path.parent()
                    .and_then(std::path::Path::file_name)
                    .and_then(|value| value.to_str()),
                path.file_stem().and_then(|value| value.to_str()),
            ) {
                return format!("{}/{}", component, name);
            }
        }
        target.to_string()
    }

    fn resolve_log_path(&self, path: &str) -> std::path::PathBuf {
        let requested = std::path::Path::new(path);
        let is_log = requested.components().any(|component| component.as_os_str() == "log");
        if is_log {
            if let Some(filename) = requested.file_name() {
                return self.cache_dir().join("log").join(filename);
            }
        }
        requested.to_path_buf()
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl IoBackend for Sr3Backend {
    async fn load_configs(&self) -> Vec<ConfigInfo> {
        let states = match self.python_states() {
            Ok(states) => states,
            Err(error) => {
                eprintln!("Failed to load Python sr3 status: {}", error);
                HashMap::new()
            }
        };
        let config_files = crate::config::resolve_patterns(vec![], "subscribe");
        let mut results = Vec::new();
        for config_file in config_files {
            let component = crate::config::detect_component(&config_file);
            let mut config = crate::Config::new();
            config.apply_component_defaults(&component);
            if config.load(&config_file).is_ok() && config.finalize().is_ok() {
                let name = config.configname.as_deref().unwrap_or("unknown");
                let state = states
                    .get(&format!("{}/{}", component, name))
                    .cloned()
                    .unwrap_or_else(|| "unknown".to_string());
                results.push(config_info_from_config(&config, &config_file, &component, state, None));
            }
        }
        results
    }

    async fn read_file(&self, path: &str) -> Result<String, String> {
        std::fs::read_to_string(self.resolve_log_path(path)).map_err(|error| error.to_string())
    }

    async fn write_file(&self, path: &str, content: &str) -> Result<(), String> {
        std::fs::write(path, content).map_err(|error| error.to_string())
    }

    async fn load_positions(&self) -> HashMap<String, (f32, f32)> {
        let path = self.config_dir.join("ui").join("node_positions.json");
        std::fs::read_to_string(path)
            .ok()
            .and_then(|data| serde_json::from_str(&data).ok())
            .unwrap_or_default()
    }

    async fn save_positions(&self, positions: HashMap<String, (f32, f32)>) -> Result<(), String> {
        let directory = self.config_dir.join("ui");
        std::fs::create_dir_all(&directory).map_err(|error| error.to_string())?;
        let data = serde_json::to_string_pretty(&positions).map_err(|error| error.to_string())?;
        std::fs::write(directory.join("node_positions.json"), data).map_err(|error| error.to_string())
    }

    async fn execute_action(&self, action: &str, target: &str) -> Result<String, String> {
        let selector = self.selector_for_path(target);
        self.run_sr3(&[action, &selector])
    }

    fn log_file_path(&self, group_path: &str, component: &str, name: &str, instance: u32) -> String {
        let mut log_dir = self.cache_dir().join("log");
        for part in std::path::Path::new(group_path).components() {
            if let std::path::Component::Normal(part) = part {
                log_dir.push(part);
            }
        }
        log_dir
            .join(format!("{}_{}_{:02}.log", component, name, instance))
            .to_string_lossy()
            .into_owned()
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub struct SshBackend {
    destination: String,
    port: Option<u16>,
    // None deliberately uses the remote sr4p default (~/.config/sr4p), so
    // lifecycle/status commands share the remote server's normal state.
    remote_config_dir: Option<String>,
    storage_namespace: String,
    legacy_positions_path: std::path::PathBuf,
    view_state_path: std::path::PathBuf,
    shared_layout_snapshot: std::sync::Mutex<HashMap<String, (f32, f32)>>,
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
struct RawStorageDirectives {
    directory: Option<String>,
    paths: Vec<String>,
    post_base_dir: Option<String>,
    path_replacements: Vec<String>,
}

#[cfg(not(target_arch = "wasm32"))]
fn is_local_view_state_key(key: &str) -> bool {
    matches!(
        key,
        SHOW_STORAGE_POSITION_KEY | GRAPH_VIEW_OFFSET_KEY | GRAPH_VIEW_ZOOM_KEY | STATUS_REFRESH_INTERVAL_KEY
    )
}

#[cfg(not(target_arch = "wasm32"))]
fn split_remote_positions(positions: HashMap<String, (f32, f32)>) -> (HashMap<String, (f32, f32)>, HashMap<String, (f32, f32)>) {
    let mut shared_layout = HashMap::new();
    let mut local_view = HashMap::new();
    for (key, value) in positions {
        if is_local_view_state_key(&key) {
            local_view.insert(key, value);
        } else {
            shared_layout.insert(key, value);
        }
    }
    (shared_layout, local_view)
}

#[cfg(not(target_arch = "wasm32"))]
fn changed_layout_positions(
    current: &HashMap<String, (f32, f32)>,
    previous: &HashMap<String, (f32, f32)>,
) -> HashMap<String, (f32, f32)> {
    current
        .iter()
        .filter(|(key, value)| !is_local_view_state_key(key) && previous.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), *value))
        .collect()
}

#[cfg(not(target_arch = "wasm32"))]
impl SshBackend {
    pub fn from_config_dir(config_dir: &str) -> Result<Self, String> {
        use std::hash::{Hash, Hasher};

        let url = url::Url::parse(config_dir).map_err(|error| error.to_string())?;
        if url.scheme() != "ssh" {
            return Err("Remote configDir must use ssh://".to_string());
        }
        if url.password().is_some() || !url.query().is_none() || !url.fragment().is_none() {
            return Err(
                "Use SSH agent authentication; passwords, query strings, and fragments are not supported in configDir"
                    .to_string(),
            );
        }

        let host = url
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| "SSH configDir must include a host".to_string())?;
        let host_for_ssh = if host.contains(':') && !host.starts_with('[') {
            format!("[{}]", host)
        } else {
            host.to_string()
        };
        let username = percent_encoding::percent_decode_str(url.username())
            .decode_utf8_lossy()
            .into_owned();
        let destination = if username.is_empty() {
            host_for_ssh.clone()
        } else {
            format!("{}@{}", username, host_for_ssh)
        };
        let remote_config_dir = percent_encoding::percent_decode_str(url.path())
            .decode_utf8_lossy()
            .into_owned();
        let remote_config_dir = if remote_config_dir.is_empty() || remote_config_dir == "/" {
            None
        } else if remote_config_dir.starts_with('/') {
            Some(remote_config_dir)
        } else {
            return Err("SSH configDir must contain an absolute remote path".to_string());
        };

        let storage_namespace = format!(
            "ssh://{}{}",
            host_for_ssh,
            url.port().map(|port| format!(":{}", port)).unwrap_or_default()
        );
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        config_dir.hash(&mut hasher);
        let local_ui_dir = crate::config::paths::get_local_user_config_dir().join("ui");
        let remote_key = format!("{:016x}", hasher.finish());
        let legacy_positions_path = local_ui_dir.join(format!("remote_{}_node_positions.json", remote_key));
        let view_state_path = local_ui_dir.join(format!("remote_{}_view_state.json", remote_key));

        Ok(Self {
            destination,
            port: url.port(),
            remote_config_dir,
            storage_namespace,
            legacy_positions_path,
            view_state_path,
            shared_layout_snapshot: std::sync::Mutex::new(HashMap::new()),
        })
    }

    fn sr4p_command(&self, args: &[&str]) -> String {
        let args = args.iter().map(|arg| shell_quote(arg)).collect::<Vec<_>>().join(" ");
        let find_sr4p = "sr4p_bin=$(command -v sr4p 2>/dev/null || true); \
            if [ -z \"$sr4p_bin\" ] && [ -x \"$HOME/.cargo/bin/sr4p\" ]; then \
                sr4p_bin=\"$HOME/.cargo/bin/sr4p\"; \
            fi; \
            if [ -z \"$sr4p_bin\" ]; then \
                echo 'sr4p not found in PATH or ~/.cargo/bin on remote host' >&2; exit 127; \
            fi; ";
        if let Some(config_dir) = &self.remote_config_dir {
            format!(
                "{}if [ {} = \"${{XDG_CONFIG_HOME:-$HOME/.config}}/sr4p\" ]; then \"$sr4p_bin\" {}; else \"$sr4p_bin\" --configDir {} {}; fi",
                find_sr4p,
                shell_quote(config_dir),
                args,
                shell_quote(config_dir),
                args
            )
        } else {
            format!("{}\"$sr4p_bin\" {}", find_sr4p, args)
        }
    }

    fn run_remote(&self, command_line: &str, input: Option<&[u8]>) -> Result<String, String> {
        use std::io::Write;
        use std::process::Stdio;

        let mut command = std::process::Command::new("ssh");
        command.arg("-T").arg("-o").arg("BatchMode=yes");
        if let Some(port) = self.port {
            command.arg("-p").arg(port.to_string());
        }
        command.arg(&self.destination).arg(command_line);

        let output = if let Some(input) = input {
            let mut child = command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|error| format!("Failed to start ssh: {}", error))?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin
                    .write_all(input)
                    .map_err(|error| format!("Failed to send data over ssh: {}", error))?;
            }
            child
                .wait_with_output()
                .map_err(|error| format!("Failed to wait for ssh: {}", error))?
        } else {
            command.output().map_err(|error| format!("Failed to start ssh: {}", error))?
        };

        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
            Err(if stderr.is_empty() {
                format!("Remote command exited with {}", output.status)
            } else {
                stderr
            })
        }
    }

    fn remote_positions_paths(&self) -> (String, String) {
        if let Some(config_dir) = &self.remote_config_dir {
            let ui_dir = format!("{}/ui", config_dir.trim_end_matches('/'));
            (shell_quote(&ui_dir), shell_quote(&format!("{}/node_positions.json", ui_dir)))
        } else {
            let ui_dir = "\"${XDG_CONFIG_HOME:-$HOME/.config}/sr4p/ui\"".to_string();
            let positions = "\"${XDG_CONFIG_HOME:-$HOME/.config}/sr4p/ui/node_positions.json\"".to_string();
            (ui_dir, positions)
        }
    }

    fn load_remote_positions(&self) -> Result<HashMap<String, (f32, f32)>, String> {
        let (_, positions_path) = self.remote_positions_paths();
        let command = format!("if [ -f {} ]; then cat -- {}; fi", positions_path, positions_path);
        let data = self.run_remote(&command, None)?;
        if data.trim().is_empty() {
            Ok(HashMap::new())
        } else {
            serde_json::from_str(&data).map_err(|error| error.to_string())
        }
    }

    fn save_remote_positions(&self, positions: &HashMap<String, (f32, f32)>) -> Result<(), String> {
        let (ui_dir, positions_path) = self.remote_positions_paths();
        let command = format!("mkdir -p {} && cat > {}", ui_dir, positions_path);
        let data = serde_json::to_string_pretty(positions).map_err(|error| error.to_string())?;
        self.run_remote(&command, Some(data.as_bytes())).map(|_| ())
    }

    fn load_remote_configs(&self) -> Result<Vec<ConfigInfo>, String> {
        let output = self.run_remote(&self.sr4p_command(&["show"]), None)?;
        let resolved = parse_show_output(&output)?;
        let states = self
            .run_remote(&self.sr4p_command(&["status"]), None)
            .map(|output| parse_status_output(&output))
            .unwrap_or_default();

        let paths: Vec<String> = resolved.iter().map(|(path, _)| path.clone()).collect();
        let raw_storage = self.load_raw_storage_directives(&paths)?;
        let mut configs: Vec<ConfigInfo> = resolved
            .into_iter()
            .map(|(file_path, config)| {
                let component = config.component.clone();
                let name = config.configname.as_deref().unwrap_or("unknown");
                let state = states
                    .get(&config_status_key(&config.group_path, &component, name))
                    .cloned()
                    .unwrap_or_else(|| "new".to_string());
                config_info_from_config(&config, &file_path, &component, state, Some(&self.storage_namespace))
            })
            .collect();

        for config in &mut configs {
            if let Some(raw) = raw_storage.get(&config.file_path) {
                if config.directory.is_none() {
                    config.directory = raw
                        .directory
                        .as_deref()
                        .map(|path| qualify_remote_storage_path(&self.storage_namespace, path));
                }
                if config.paths.is_empty() {
                    config.paths = raw
                        .paths
                        .iter()
                        .map(|path| qualify_remote_storage_path(&self.storage_namespace, path))
                        .collect();
                }
                if config.path_replacements.is_empty() {
                    config.path_replacements = raw.path_replacements.clone();
                }
                if config.post_base_dir.is_none() && should_read_post_base_dir(&config.component, raw.post_base_dir.is_some()) {
                    config.post_base_dir = raw
                        .post_base_dir
                        .as_deref()
                        .map(|path| qualify_remote_storage_path(&self.storage_namespace, path));
                }
            }
        }

        Ok(configs)
    }

    fn load_raw_storage_directives(&self, config_files: &[String]) -> Result<HashMap<String, RawStorageDirectives>, String> {
        if config_files.is_empty() {
            return Ok(HashMap::new());
        }
        let files = config_files
            .iter()
            .map(|path| shell_quote(path))
            .collect::<Vec<_>>()
            .join(" ");
        let command = format!(
            "grep -H -E '^[[:space:]]*(directory|path|post_baseDir|pathReplace)[[:space:]]+' -- {} 2>/dev/null || true",
            files
        );
        let output = self.run_remote(&command, None)?;
        Ok(parse_raw_storage_directives(&output))
    }

    fn read_remote_file(&self, path: &str) -> Result<String, String> {
        let log_prefix = std::path::Path::new("/tmp/sr4p_no_state_cache/log");
        let path = std::path::Path::new(path);
        let command = if path.starts_with(log_prefix) {
            let relative_log_path = path
                .strip_prefix(log_prefix)
                .map_err(|error| format!("Invalid remote log path: {}", error))?;
            let relative_log_path = relative_log_path.to_string_lossy();
            if relative_log_path.is_empty() {
                return Err("Invalid remote log path".to_string());
            }
            if let Some(config_dir) = &self.remote_config_dir {
                let sentinel_path = shell_quote(&path.to_string_lossy());
                let default_path = format!("\"$HOME/.cache/sr4p/log/\"{}", shell_quote(&relative_log_path));
                format!(
                    "if [ {} = \"${{XDG_CONFIG_HOME:-$HOME/.config}}/sr4p\" ]; then tail -n 200 -- {}; else tail -n 200 -- {}; fi",
                    shell_quote(config_dir),
                    default_path,
                    sentinel_path
                )
            } else {
                format!("tail -n 200 -- \"$HOME/.cache/sr4p/log/\"{}", shell_quote(&relative_log_path))
            }
        } else {
            format!("cat -- {}", shell_quote(&path.to_string_lossy()))
        };
        self.run_remote(&command, None)
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn parse_raw_storage_directives(output: &str) -> HashMap<String, RawStorageDirectives> {
    let mut directives: HashMap<String, RawStorageDirectives> = HashMap::new();
    for line in output.lines() {
        let Some((config_file, setting)) = line.split_once(':') else {
            continue;
        };
        let mut parts = setting.trim().splitn(2, char::is_whitespace);
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(value) = parts.next().map(str::trim).filter(|value| !value.is_empty()) else {
            continue;
        };
        let entry = directives.entry(config_file.to_string()).or_default();
        match key {
            "directory" => entry.directory = Some(value.to_string()),
            "path" => entry.paths.push(value.to_string()),
            "post_baseDir" => entry.post_base_dir = Some(value.to_string()),
            "pathReplace" => entry.path_replacements.push(value.to_string()),
            _ => {}
        }
    }
    directives
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl IoBackend for SshBackend {
    async fn load_configs(&self) -> Vec<ConfigInfo> {
        match self.load_remote_configs() {
            Ok(configs) => {
                if configs.is_empty() {
                    eprintln!(
                        "No configs found in remote configDir {}; use ssh://host for the remote default or specify the config directory itself",
                        self.remote_config_dir.as_deref().unwrap_or("(remote default)")
                    );
                }
                configs
            }
            Err(error) => {
                eprintln!("Failed to load remote configurations over SSH: {}", error);
                Vec::new()
            }
        }
    }

    async fn read_file(&self, path: &str) -> Result<String, String> {
        self.read_remote_file(path)
    }

    async fn write_file(&self, path: &str, content: &str) -> Result<(), String> {
        let command = format!("cat > {}", shell_quote(path));
        self.run_remote(&command, Some(content.as_bytes())).map(|_| ())
    }

    async fn load_positions(&self) -> HashMap<String, (f32, f32)> {
        let legacy_positions: HashMap<String, (f32, f32)> = std::fs::read_to_string(&self.legacy_positions_path)
            .ok()
            .and_then(|data| serde_json::from_str(&data).ok())
            .unwrap_or_default();
        let mut layout_positions = match self.load_remote_positions() {
            Ok(positions) => positions
                .into_iter()
                .filter(|(key, _)| !is_local_view_state_key(key))
                .collect(),
            Err(error) => {
                eprintln!("Failed to load remote node positions: {}", error);
                HashMap::new()
            }
        };
        if layout_positions.is_empty() {
            layout_positions.extend(
                legacy_positions
                    .iter()
                    .filter(|(key, _)| !is_local_view_state_key(key))
                    .map(|(key, value)| (key.clone(), *value)),
            );
            if !layout_positions.is_empty() {
                if let Err(error) = self.save_remote_positions(&layout_positions) {
                    eprintln!("Failed to migrate node positions to remote host: {}", error);
                }
            }
        }
        if let Ok(mut snapshot) = self.shared_layout_snapshot.lock() {
            *snapshot = layout_positions.clone();
        }

        let mut view_state: HashMap<String, (f32, f32)> = std::fs::read_to_string(&self.view_state_path)
            .ok()
            .and_then(|data| serde_json::from_str(&data).ok())
            .unwrap_or_default();
        if view_state.is_empty() {
            view_state.extend(legacy_positions.into_iter().filter(|(key, _)| is_local_view_state_key(key)));
            if !view_state.is_empty() {
                if let Some(parent) = self.view_state_path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                if let Ok(data) = serde_json::to_string_pretty(&view_state) {
                    let _ = std::fs::write(&self.view_state_path, data);
                }
            }
        }
        layout_positions.extend(view_state);
        layout_positions
    }

    async fn save_positions(&self, positions: HashMap<String, (f32, f32)>) -> Result<(), String> {
        let (layout_positions, view_state) = split_remote_positions(positions);
        let snapshot = self.shared_layout_snapshot.lock().map_err(|error| error.to_string())?.clone();
        let changed_layout = changed_layout_positions(&layout_positions, &snapshot);
        if !changed_layout.is_empty() {
            let mut merged_remote = self.load_remote_positions()?;
            merged_remote.extend(changed_layout);
            self.save_remote_positions(&merged_remote)?;
            *self.shared_layout_snapshot.lock().map_err(|error| error.to_string())? = merged_remote;
        }
        let directory = self
            .view_state_path
            .parent()
            .ok_or_else(|| "Invalid local UI view-state path".to_string())?;
        std::fs::create_dir_all(directory).map_err(|error| error.to_string())?;
        let data = serde_json::to_string_pretty(&view_state).map_err(|error| error.to_string())?;
        std::fs::write(&self.view_state_path, data).map_err(|error| error.to_string())
    }

    async fn execute_action(&self, action: &str, target: &str) -> Result<String, String> {
        self.run_remote(&self.sr4p_command(&[action, target]), None)
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(not(target_arch = "wasm32"))]
fn parse_show_output(output: &str) -> Result<Vec<(String, crate::Config)>, String> {
    let mut resolved = Vec::new();
    let mut current_path = None;
    let mut json = String::new();

    let parse_current = |path: String, json: &str| -> Result<(String, crate::Config), String> {
        let config =
            serde_json::from_str(json).map_err(|error| format!("Failed to parse resolved config {}: {}", path, error))?;
        Ok((path, config))
    };

    for line in output.lines() {
        if let Some(header) = line.strip_prefix("--- Configuration: ") {
            if let Some(path) = current_path.take() {
                resolved.push(parse_current(path, json.trim())?);
                json.clear();
            }
            current_path = Some(
                header
                    .strip_suffix(" ---")
                    .ok_or_else(|| "Malformed sr4p show output header".to_string())?
                    .to_string(),
            );
        } else if current_path.is_some() {
            json.push_str(line);
            json.push('\n');
        }
    }

    if let Some(path) = current_path {
        resolved.push(parse_current(path, json.trim())?);
    }
    Ok(resolved)
}

#[cfg(not(target_arch = "wasm32"))]
fn parse_status_output(output: &str) -> HashMap<String, String> {
    let mut states = HashMap::new();
    let mut in_table = false;
    let mut group_path = String::new();
    for line in output.lines() {
        if line.starts_with("Group/Component/Config") || line.starts_with("Component/Config") {
            in_table = true;
            continue;
        }
        if let Some(group) = line.strip_prefix("Grouping: ") {
            group_path = if group == "default" {
                String::new()
            } else {
                group.to_string()
            };
            continue;
        }
        if !in_table || line.starts_with("---") {
            continue;
        }
        let mut columns = line.split_whitespace();
        if let (Some(name), Some(state)) = (columns.next(), columns.next()) {
            if name.contains('/') {
                let key = if group_path.is_empty() {
                    name.to_string()
                } else {
                    format!("{}/{}", group_path, name)
                };
                states.insert(key, state.to_string());
            }
        }
    }
    states
}

#[cfg(not(target_arch = "wasm32"))]
fn parse_python_dump_states(output: &str) -> Result<HashMap<String, String>, String> {
    let processes_key = output
        .find("\"Processes\"")
        .ok_or_else(|| "Python sr3 dump has no Processes section".to_string())?;
    let json_start = output[..processes_key]
        .rfind('{')
        .ok_or_else(|| "Python sr3 dump has no JSON object start".to_string())?;
    let mut deserializer = serde_json::Deserializer::from_str(&output[json_start..]);
    let dump = serde_json::Value::deserialize(&mut deserializer)
        .map_err(|error| format!("Failed to parse Python sr3 dump: {}", error))?;
    let configs = dump
        .get("Configs")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| "Python sr3 dump has no Configs object".to_string())?;

    let mut states = HashMap::new();
    for (component, component_configs) in configs {
        let Some(component_configs) = component_configs.as_object() else {
            continue;
        };
        for (name, config) in component_configs {
            let Some(state) = config.get("status").and_then(serde_json::Value::as_str) else {
                continue;
            };
            states.insert(format!("{}/{}", component, name), state.to_string());
        }
    }
    Ok(states)
}

pub struct WebBackend {
    pub base_url: String,
}

#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
impl IoBackend for WebBackend {
    async fn load_configs(&self) -> Vec<ConfigInfo> {
        let url = format!("{}/api/configs", self.base_url);
        log::info!("Fetching configs from {}", url);
        match reqwest::get(&url).await {
            Ok(resp) => {
                log::info!("Fetch status: {}", resp.status());
                match resp.json::<Vec<ConfigInfo>>().await {
                    Ok(configs) => {
                        log::info!("Successfully parsed {} configs", configs.len());
                        configs
                    }
                    Err(e) => {
                        log::error!("Failed to parse configs JSON: {}", e);
                        Vec::new()
                    }
                }
            }
            Err(e) => {
                log::error!("Fetch failed: {}", e);
                Vec::new()
            }
        }
    }

    async fn read_file(&self, path: &str) -> Result<String, String> {
        let url = format!("{}/api/read?path={}", self.base_url, urlencoding::encode(path));
        match reqwest::get(&url).await {
            Ok(resp) => resp.text().await.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        }
    }

    async fn write_file(&self, path: &str, content: &str) -> Result<(), String> {
        let url = format!("{}/api/write?path={}", self.base_url, urlencoding::encode(path));
        let client = reqwest::Client::new();
        match client.post(&url).body(content.to_string()).send().await {
            Ok(resp) => {
                if resp.status().is_success() {
                    Ok(())
                } else {
                    Err(format!("Server error: {}", resp.status()))
                }
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn load_positions(&self) -> HashMap<String, (f32, f32)> {
        let url = format!("{}/api/positions", self.base_url);
        match reqwest::get(&url).await {
            Ok(resp) => resp.json().await.unwrap_or_default(),
            Err(_) => HashMap::new(),
        }
    }

    async fn save_positions(&self, positions: HashMap<String, (f32, f32)>) -> Result<(), String> {
        let url = format!("{}/api/positions", self.base_url);
        let client = reqwest::Client::new();
        match client.post(&url).json(&positions).send().await {
            Ok(resp) => {
                if resp.status().is_success() {
                    Ok(())
                } else {
                    Err(format!("Server error: {}", resp.status()))
                }
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn execute_action(&self, action: &str, target: &str) -> Result<String, String> {
        let url = format!("{}/api/action", self.base_url);
        let client = reqwest::Client::new();

        #[derive(serde::Serialize)]
        struct ActionPayload {
            action: String,
            target: String,
        }

        let payload = ActionPayload {
            action: action.to_string(),
            target: target.to_string(),
        };

        match client.post(&url).json(&payload).send().await {
            Ok(resp) => {
                let status = resp.status();
                if let Ok(text) = resp.text().await {
                    if status.is_success() {
                        Ok(text)
                    } else {
                        Err(text)
                    }
                } else {
                    Err("Failed to read response body".to_string())
                }
            }
            Err(e) => Err(e.to_string()),
        }
    }
}

use std::sync::Arc;

pub struct OpenEditor {
    pub window_key: String,
    pub file_path: String,
    pub content: String,
    pub node_name: String,
    pub node_component: String,
    pub mode: ConfigWindowMode,
    pub log_lines: Vec<String>,
    pub last_log_fetch_time: f64,
    pub save_status: Option<String>,
    pub is_open: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigWindowMode {
    Edit,
    Show,
}

fn config_window_key(file_path: &str, mode: ConfigWindowMode) -> String {
    let mode_key = match mode {
        ConfigWindowMode::Edit => "edit",
        ConfigWindowMode::Show => "show",
    };
    format!("{}::{}", file_path, mode_key)
}

pub struct MyApp {
    pub nodes: Vec<Node>,
    pub exchange_nodes: Vec<ExchangeNode>,
    pub broker_nodes: Vec<BrokerNode>,
    pub edges: Vec<Edge>,
    pub storage_nodes: Vec<StorageNode>,
    pub show_storage: bool,
    pub selected_configs: HashSet<String>,
    pub selected_exchanges: HashSet<String>,
    pub selected_brokers: HashSet<String>,
    pub selected_storage: HashSet<String>,
    pub selection_start: Option<egui::Pos2>,
    pub selection_rect: Option<egui::Rect>,
    pub group_drag_active: bool,
    pub middle_pan_active: bool,
    pub layout_needs_save: bool,
    pub zoom: f32,
    pub offset: egui::Vec2,
    pub open_editors: HashMap<String, OpenEditor>,
    pub save_status: Option<String>,
    pub status_refresh_interval_secs: u32,
    pub last_status_refresh_time: Option<f64>,
    #[cfg(not(target_arch = "wasm32"))]
    pub backend: Arc<dyn IoBackend + Send + Sync>,
    #[cfg(target_arch = "wasm32")]
    pub backend: Arc<dyn IoBackend>,
    pub async_load_result: Arc<std::sync::Mutex<Option<Result<(String, String, String, String, ConfigWindowMode), String>>>>,
    pub async_save_result: Arc<std::sync::Mutex<Option<Result<String, String>>>>,
    pub async_log_result: Arc<std::sync::Mutex<Option<Result<(String, Vec<String>), String>>>>,
    pub needs_refresh: bool,
}

impl MyApp {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new(backend: Arc<dyn IoBackend + Send + Sync>) -> Self {
        Self {
            nodes: Vec::new(),
            exchange_nodes: Vec::new(),
            broker_nodes: Vec::new(),
            edges: Vec::new(),
            storage_nodes: Vec::new(),
            show_storage: true,
            selected_configs: HashSet::new(),
            selected_exchanges: HashSet::new(),
            selected_brokers: HashSet::new(),
            selected_storage: HashSet::new(),
            selection_start: None,
            selection_rect: None,
            group_drag_active: false,
            middle_pan_active: false,
            layout_needs_save: false,
            zoom: 1.0,
            offset: egui::Vec2::ZERO,
            open_editors: HashMap::new(),
            save_status: None,
            status_refresh_interval_secs: DEFAULT_STATUS_REFRESH_INTERVAL_SECS,
            last_status_refresh_time: None,
            backend,
            async_load_result: Arc::new(std::sync::Mutex::new(None)),
            async_save_result: Arc::new(std::sync::Mutex::new(None)),
            async_log_result: Arc::new(std::sync::Mutex::new(None)),
            needs_refresh: false,
        }
    }

    #[cfg(target_arch = "wasm32")]
    pub fn new(backend: Arc<dyn IoBackend>) -> Self {
        Self {
            nodes: Vec::new(),
            exchange_nodes: Vec::new(),
            broker_nodes: Vec::new(),
            edges: Vec::new(),
            storage_nodes: Vec::new(),
            show_storage: true,
            selected_configs: HashSet::new(),
            selected_exchanges: HashSet::new(),
            selected_brokers: HashSet::new(),
            selected_storage: HashSet::new(),
            selection_start: None,
            selection_rect: None,
            group_drag_active: false,
            middle_pan_active: false,
            layout_needs_save: false,
            zoom: 1.0,
            offset: egui::Vec2::ZERO,
            open_editors: HashMap::new(),
            save_status: None,
            status_refresh_interval_secs: DEFAULT_STATUS_REFRESH_INTERVAL_SECS,
            last_status_refresh_time: None,
            backend,
            async_load_result: Arc::new(std::sync::Mutex::new(None)),
            async_save_result: Arc::new(std::sync::Mutex::new(None)),
            async_log_result: Arc::new(std::sync::Mutex::new(None)),
            needs_refresh: false,
        }
    }

    pub fn fetch_logs_for(&mut self, file_path: &str, _ctx: &egui::Context) {
        let editor = match self.open_editors.get(file_path) {
            Some(ed) => ed,
            None => return,
        };

        let name = editor.node_name.clone();
        let comp = editor.node_component.clone();
        let path_key = file_path.to_string();
        let group_path = self
            .nodes
            .iter()
            .find(|node| node.info.file_path == editor.file_path)
            .map(|node| node.info.group_path.as_str())
            .unwrap_or("");

        let path_str = self.backend.log_file_path(group_path, &comp, &name, 1);
        let backend = self.backend.clone();

        #[cfg(not(target_arch = "wasm32"))]
        {
            let lines = match pollster::block_on(backend.read_file(&path_str)) {
                Ok(content) => {
                    let mut l: Vec<String> = content.lines().map(|s| s.to_string()).collect();
                    if l.len() > 200 {
                        l = l[l.len() - 200..].to_vec();
                    }
                    if l.is_empty() {
                        vec!["(Log file is empty)".to_string()]
                    } else {
                        l
                    }
                }
                Err(_) => {
                    vec![format!("(No log file found at {})", path_str)]
                }
            };
            if let Some(ed) = self.open_editors.get_mut(&path_key) {
                ed.log_lines = lines;
            }
        }

        #[cfg(target_arch = "wasm32")]
        {
            let log_res = self.async_log_result.clone();
            let ctx_clone = _ctx.clone();
            wasm_bindgen_futures::spawn_local(async move {
                let res = match backend.read_file(&path_str).await {
                    Ok(content) => {
                        let mut l: Vec<String> = content.lines().map(|s| s.to_string()).collect();
                        if l.len() > 200 {
                            l = l[l.len() - 200..].to_vec();
                        }
                        if l.is_empty() {
                            Ok((path_key.clone(), vec!["(Log file is empty)".to_string()]))
                        } else {
                            Ok((path_key.clone(), l))
                        }
                    }
                    Err(_) => Ok((path_key.clone(), vec![format!("(No log file found at {})", path_str)])),
                };
                if let Ok(mut guard) = log_res.lock() {
                    *guard = Some(res);
                }
                ctx_clone.request_repaint();
            });
        }
    }

    fn open_config_window(
        &mut self,
        path: String,
        name: String,
        component: String,
        mode: ConfigWindowMode,
        _ctx: &egui::Context,
    ) {
        let window_key = config_window_key(&path, mode);
        if let Some(editor) = self.open_editors.get_mut(&window_key) {
            if mode == ConfigWindowMode::Edit {
                editor.is_open = true;
                return;
            }
        }

        let backend = self.backend.clone();
        #[cfg(not(target_arch = "wasm32"))]
        {
            let content_result = match mode {
                ConfigWindowMode::Edit => pollster::block_on(backend.read_file(&path)),
                ConfigWindowMode::Show => pollster::block_on(backend.execute_action("show", &path)),
            };
            match content_result {
                Ok(content) => {
                    let editor = OpenEditor {
                        window_key: window_key.clone(),
                        file_path: path.clone(),
                        content,
                        node_name: name,
                        node_component: component,
                        mode,
                        log_lines: Vec::new(),
                        last_log_fetch_time: -100.0,
                        save_status: None,
                        is_open: true,
                    };
                    self.open_editors.insert(window_key, editor);
                }
                Err(e) => {
                    self.save_status = Some(format!("Failed to load configuration: {}", e));
                }
            }
        }

        #[cfg(target_arch = "wasm32")]
        {
            self.save_status = Some(match mode {
                ConfigWindowMode::Edit => "Loading configuration...".to_string(),
                ConfigWindowMode::Show => "Resolving configuration...".to_string(),
            });
            let loader = self.async_load_result.clone();
            let ctx_clone = _ctx.clone();
            wasm_bindgen_futures::spawn_local(async move {
                let res = match mode {
                    ConfigWindowMode::Edit => backend.read_file(&path).await,
                    ConfigWindowMode::Show => backend.execute_action("show", &path).await,
                };
                if let Ok(mut guard) = loader.lock() {
                    *guard = Some(res.map(|content| (path, content, name, component, mode)));
                }
                ctx_clone.request_repaint();
            });
        }
    }

    pub fn sync_configs(&mut self) {
        // This needs to be async or handled via a message channel.
        // For simplicity in this turn, we'll let the binary handle the initial load.
    }

    pub fn build_graph(&mut self, config_infos: Vec<ConfigInfo>, positions: HashMap<String, (f32, f32)>) {
        self.nodes.clear();
        self.exchange_nodes.clear();
        self.broker_nodes.clear();
        self.edges.clear();
        self.storage_nodes.clear();
        self.selected_configs.clear();
        self.selected_exchanges.clear();
        self.selected_brokers.clear();
        self.selected_storage.clear();
        self.selection_start = None;
        self.selection_rect = None;
        self.group_drag_active = false;
        self.show_storage = positions
            .get(SHOW_STORAGE_POSITION_KEY)
            .map(|&(value, _)| value > 0.5)
            .unwrap_or(true);
        if let Some(&(x, y)) = positions.get(GRAPH_VIEW_OFFSET_KEY) {
            if x.is_finite() && y.is_finite() {
                self.offset = egui::vec2(x, y);
            }
        }
        if let Some(&(zoom, _)) = positions.get(GRAPH_VIEW_ZOOM_KEY) {
            if zoom.is_finite() && zoom > 0.0 {
                self.zoom = zoom;
            }
        }
        if let Some(&(interval, _)) = positions.get(STATUS_REFRESH_INTERVAL_KEY) {
            if interval.is_finite() && interval >= 0.0 && interval <= 60.0 {
                let interval = interval.round() as u32;
                if STATUS_REFRESH_INTERVAL_CHOICES.contains(&interval) {
                    self.status_refresh_interval_secs = interval;
                }
            }
        }
        let mut exchange_to_idx: HashMap<String, usize> = HashMap::new();
        let mut broker_to_idx: HashMap<String, usize> = HashMap::new();
        let mut external_broker_edges: HashSet<(usize, usize, String, bool)> = HashSet::new();
        let mut path_to_storage: HashMap<String, usize> = HashMap::new();

        for info in &config_infos {
            for exchange in info
                .publisher_links
                .iter()
                .chain(info.subscription_links.iter())
                .map(|link| &link.exchange)
            {
                if exchange.is_empty() {
                    continue;
                }
                if !exchange_to_idx.contains_key(exchange) {
                    let idx = self.exchange_nodes.len();
                    let pos = positions
                        .get(&format!("exchange:{}", exchange))
                        .map(|&(x, y)| egui::pos2(x, y))
                        .unwrap_or(egui::Pos2::ZERO);
                    self.exchange_nodes.push(ExchangeNode {
                        name: exchange.clone(),
                        pos,
                        external_broker: false,
                    });
                    exchange_to_idx.insert(exchange.clone(), idx);
                }
            }
        }

        for (i, info) in config_infos.into_iter().enumerate() {
            let color = config_state_color(&info.state);

            let position_key = config_position_key(&info);
            let pos = positions
                .get(&position_key)
                .or_else(|| {
                    if info.group_path.is_empty() {
                        positions.get(&info.name)
                    } else {
                        None
                    }
                })
                .map(|&(x, y)| egui::pos2(x, y))
                .unwrap_or(egui::Pos2::ZERO);

            self.nodes.push(Node { info, pos, color });

            if let Some(directory) = &self.nodes[i].info.directory {
                let write_directory = normalize_storage_path(directory);
                add_storage_reference(
                    &mut self.storage_nodes,
                    &mut path_to_storage,
                    &positions,
                    &write_directory,
                    i,
                    false,
                    &self.nodes[i].info.write_protocol,
                    false,
                );
            }
            for path in &self.nodes[i].info.paths {
                let read_directory = normalize_storage_path(path);
                add_storage_reference(
                    &mut self.storage_nodes,
                    &mut path_to_storage,
                    &positions,
                    &read_directory,
                    i,
                    true,
                    &self.nodes[i].info.read_protocol,
                    false,
                );
            }
            if should_read_post_base_dir(&self.nodes[i].info.component, self.nodes[i].info.post_base_dir.is_some()) {
                let post_base_dir = self.nodes[i].info.post_base_dir.as_ref().unwrap();
                add_storage_reference(
                    &mut self.storage_nodes,
                    &mut path_to_storage,
                    &positions,
                    post_base_dir,
                    i,
                    true,
                    "file:",
                    false,
                );
            }
        }

        for (idx, node) in self.nodes.iter().enumerate() {
            for publisher in &node.info.publisher_links {
                if let Some(&exchange_idx) = exchange_to_idx.get(&publisher.exchange) {
                    self.edges.push(Edge {
                        start: GraphEndpoint::Config(idx),
                        end: GraphEndpoint::Exchange(exchange_idx),
                        exchange: publisher.exchange.clone(),
                        label: publisher.topic.clone(),
                    });
                }
            }
            for subscription in &node.info.subscription_links {
                if let Some(&exchange_idx) = exchange_to_idx.get(&subscription.exchange) {
                    self.edges.push(Edge {
                        start: GraphEndpoint::Exchange(exchange_idx),
                        end: GraphEndpoint::Config(idx),
                        exchange: subscription.exchange.clone(),
                        label: subscription.topic.clone(),
                    });
                }
            }
            for (outgoing, exchange_links, fallback_broker_id) in [
                (false, &node.info.subscription_links, node.info.broker_id.as_deref()),
                (true, &node.info.publisher_links, node.info.post_broker_id.as_deref()),
            ] {
                for exchange_link in exchange_links {
                    let Some(host) = exchange_link
                        .broker_id
                        .as_deref()
                        .or(fallback_broker_id)
                        .and_then(broker_host_identity)
                    else {
                        continue;
                    };
                    if node.info.reference_broker_hosts.is_empty()
                        || node
                            .info
                            .reference_broker_hosts
                            .iter()
                            .any(|reference_host| reference_host.eq_ignore_ascii_case(&host))
                    {
                        continue;
                    }

                    let Some(&exchange_idx) = exchange_to_idx.get(&exchange_link.exchange) else {
                        continue;
                    };
                    let broker_idx = *broker_to_idx.entry(host.clone()).or_insert_with(|| {
                        let idx = self.broker_nodes.len();
                        let pos = positions
                            .get(&format!("broker:{}", host))
                            .map(|&(x, y)| egui::pos2(x, y))
                            .unwrap_or(egui::Pos2::ZERO);
                        self.broker_nodes.push(BrokerNode { host: host.clone(), pos });
                        idx
                    });
                    let label = if outgoing {
                        exchange_link.topic.clone()
                    } else {
                        node.info.broker_topic_prefix.clone()
                    };
                    if !external_broker_edges.insert((broker_idx, exchange_idx, label.clone(), outgoing)) {
                        continue;
                    }
                    self.exchange_nodes[exchange_idx].external_broker = true;
                    let (start, end) = if outgoing {
                        (GraphEndpoint::Exchange(exchange_idx), GraphEndpoint::Broker(broker_idx))
                    } else {
                        (GraphEndpoint::Broker(broker_idx), GraphEndpoint::Exchange(exchange_idx))
                    };
                    self.edges.push(Edge {
                        start,
                        end,
                        exchange: exchange_link.exchange.clone(),
                        label,
                    });
                }
            }
        }

        infer_broker_storage_reads(&self.nodes, &mut self.storage_nodes);

        let mut path_replace_writes = Vec::new();
        for storage in &self.storage_nodes {
            for link in &storage.readers {
                let replacements = &self.nodes[link.config_idx].info.path_replacements;
                if let Some(output_path) = apply_path_replacements(&storage.path, replacements) {
                    path_replace_writes.push((link.config_idx, output_path));
                }
            }
        }
        for (config_idx, output_path) in path_replace_writes {
            let output_path = normalize_storage_path(&output_path);
            add_storage_reference(
                &mut self.storage_nodes,
                &mut path_to_storage,
                &positions,
                &output_path,
                config_idx,
                false,
                "file:",
                true,
            );
        }
        infer_broker_storage_reads(&self.nodes, &mut self.storage_nodes);

        let layout_version = positions
            .get(HIERARCHICAL_LAYOUT_VERSION_KEY)
            .map(|&(version, _)| version)
            .unwrap_or_default();
        let force_hierarchical = layout_version < HIERARCHICAL_LAYOUT_VERSION;
        let layout_changed = apply_hierarchical_layout(
            &mut self.nodes,
            &mut self.exchange_nodes,
            &mut self.broker_nodes,
            &mut self.storage_nodes,
            &self.edges,
            &positions,
            force_hierarchical,
        );
        self.layout_needs_save = force_hierarchical || layout_changed;
    }

    fn update_node_states(&mut self, configs: Vec<ConfigInfo>) {
        let states_by_path: HashMap<String, String> =
            configs.into_iter().map(|config| (config.file_path, config.state)).collect();
        for node in &mut self.nodes {
            if let Some(state) = states_by_path.get(&node.info.file_path) {
                node.info.state.clone_from(state);
                node.color = config_state_color(state);
            }
        }
    }
}

fn add_storage_reference(
    storage_nodes: &mut Vec<StorageNode>,
    path_to_storage: &mut HashMap<String, usize>,
    positions: &HashMap<String, (f32, f32)>,
    path: &str,
    config_idx: usize,
    reads: bool,
    protocol: &str,
    inferred: bool,
) {
    let storage_idx = if let Some(&idx) = path_to_storage.get(path) {
        idx
    } else {
        let idx = storage_nodes.len();
        let storage_pos = positions
            .get(&format!("storage:{}", path))
            .map(|&(x, y)| egui::pos2(x, y))
            .unwrap_or(egui::Pos2::ZERO);
        storage_nodes.push(StorageNode {
            path: path.to_string(),
            pos: storage_pos,
            readers: Vec::new(),
            writers: Vec::new(),
        });
        path_to_storage.insert(path.to_string(), idx);
        idx
    };

    let configs = if reads {
        &mut storage_nodes[storage_idx].readers
    } else {
        &mut storage_nodes[storage_idx].writers
    };
    if !configs
        .iter()
        .any(|link| link.config_idx == config_idx && link.protocol == protocol)
    {
        configs.push(StorageLink {
            config_idx,
            protocol: protocol.to_string(),
            inferred,
        });
    }
}

fn infer_broker_storage_reads(nodes: &[Node], storage_nodes: &mut [StorageNode]) {
    let mut publishers_by_exchange: HashMap<&str, Vec<(usize, Option<&str>)>> = HashMap::new();
    let mut subscribers_by_exchange: HashMap<&str, Vec<(usize, Option<&str>)>> = HashMap::new();
    for (config_idx, node) in nodes.iter().enumerate() {
        for publisher in &node.info.publisher_links {
            publishers_by_exchange.entry(&publisher.exchange).or_default().push((
                config_idx,
                publisher.broker_id.as_deref().or(node.info.post_broker_id.as_deref()),
            ));
        }
        for subscription in &node.info.subscription_links {
            subscribers_by_exchange.entry(&subscription.exchange).or_default().push((
                config_idx,
                subscription.broker_id.as_deref().or(node.info.broker_id.as_deref()),
            ));
        }
    }

    let mut inferred_reads = Vec::new();
    for (exchange, publisher_links) in &publishers_by_exchange {
        let Some(subscriber_links) = subscribers_by_exchange.get(exchange) else {
            continue;
        };
        for &(source_idx, source_broker_id) in publisher_links {
            let source = &nodes[source_idx].info;
            // A publisher with output storage serves that output to the next
            // consumer. If it has no output store, pass its known input storage
            // through instead (for storage-less relays such as winnow/shovel).
            let source_has_output_storage = storage_nodes
                .iter()
                .any(|storage| storage.writers.iter().any(|link| link.config_idx == source_idx));
            for &(target_idx, target_broker_id) in subscriber_links {
                if source_broker_id.is_none() || source_broker_id != target_broker_id {
                    continue;
                }

                let protocol = source
                    .post_base_url
                    .as_deref()
                    .map(post_base_url_prefix_label)
                    .unwrap_or_else(|| source.write_protocol.clone());
                for (storage_idx, storage) in storage_nodes.iter().enumerate() {
                    let source_uses_storage = if source_has_output_storage {
                        storage.writers.iter().any(|link| link.config_idx == source_idx)
                    } else {
                        storage.readers.iter().any(|link| link.config_idx == source_idx)
                    };
                    if source_uses_storage {
                        inferred_reads.push((storage_idx, target_idx, protocol.clone()));
                    }
                }
            }
        }
    }
    for (storage_idx, target_idx, protocol) in inferred_reads {
        let readers = &mut storage_nodes[storage_idx].readers;
        if !readers.iter().any(|link| link.config_idx == target_idx) {
            readers.push(StorageLink {
                config_idx: target_idx,
                protocol,
                inferred: true,
            });
        }
    }
}

fn apply_path_replacements(path: &str, rules: &[String]) -> Option<String> {
    let mut output = path.to_string();
    for rule in rules {
        let Some((pattern, replacement)) = rule.split_once(',') else {
            continue;
        };
        if pattern.is_empty() {
            continue;
        }
        if let Some(replaced) = replace_storage_path_once(&output, pattern, replacement) {
            output = replaced;
        }
    }
    (output != path).then_some(output)
}

fn replace_storage_path_once(path: &str, pattern: &str, replacement: &str) -> Option<String> {
    let (prefix, path_part) = if let Some((scheme, remainder)) = path.split_once("://") {
        let slash = remainder.find('/')?;
        let authority_end = slash + scheme.len() + 3;
        (&path[..authority_end], &path[authority_end..])
    } else {
        ("", path)
    };
    let replaced = path_part.replacen(pattern, replacement, 1);
    (replaced != path_part).then(|| format!("{}{}", prefix, replaced))
}

fn estimated_config_node_size(info: &ConfigInfo) -> egui::Vec2 {
    let name_width = info.name.chars().count() as f32 * 14.0;
    let component_width = info.component.chars().count() as f32 * 10.0;
    egui::vec2(name_width.max(component_width) + 30.0, 55.0)
}

fn config_position_key(info: &ConfigInfo) -> String {
    if info.group_path.is_empty() {
        info.name.clone()
    } else {
        format!("{}/{}/{}", info.group_path, info.component, info.name)
    }
}

fn config_group_frames(nodes: &[Node], zoom: f32, offset: egui::Vec2) -> Vec<(String, egui::Rect)> {
    let mut group_bounds: HashMap<String, egui::Rect> = HashMap::new();
    for node in nodes {
        let center = (node.pos.to_vec2() * zoom + offset).to_pos2();
        let config_rect = egui::Rect::from_center_size(center, estimated_config_node_size(&node.info) * zoom);
        let mut group_path = String::new();
        if node.info.group_path.is_empty() {
            group_bounds
                .entry(String::new())
                .and_modify(|bounds| {
                    *bounds = egui::Rect::from_min_max(
                        egui::pos2(bounds.min.x.min(config_rect.min.x), bounds.min.y.min(config_rect.min.y)),
                        egui::pos2(bounds.max.x.max(config_rect.max.x), bounds.max.y.max(config_rect.max.y)),
                    );
                })
                .or_insert(config_rect);
        } else {
            for segment in node.info.group_path.split('/').filter(|segment| !segment.is_empty()) {
                if !group_path.is_empty() {
                    group_path.push('/');
                }
                group_path.push_str(segment);
                group_bounds
                    .entry(group_path.clone())
                    .and_modify(|bounds| {
                        *bounds = egui::Rect::from_min_max(
                            egui::pos2(bounds.min.x.min(config_rect.min.x), bounds.min.y.min(config_rect.min.y)),
                            egui::pos2(bounds.max.x.max(config_rect.max.x), bounds.max.y.max(config_rect.max.y)),
                        );
                    })
                    .or_insert(config_rect);
            }
        }
    }

    let group_depth = |group: &str| if group.is_empty() { 0 } else { group.matches('/').count() + 1 };
    let max_depth = group_bounds.keys().map(|group| group_depth(group)).max().unwrap_or(0);
    let mut frames: Vec<_> = group_bounds
        .into_iter()
        .map(|(group, bounds)| {
            let depth = group_depth(&group);
            let top_padding = 26.0 + max_depth.saturating_sub(depth) as f32 * 13.0;
            (
                group,
                egui::Rect::from_min_max(
                    bounds.min - egui::vec2(12.0 * zoom, top_padding * zoom),
                    bounds.max + egui::vec2(12.0 * zoom, 12.0 * zoom),
                ),
            )
        })
        .collect();
    frames.sort_by(|(left, _), (right, _)| group_depth(left).cmp(&group_depth(right)).then_with(|| left.cmp(right)));
    frames
}

fn estimated_exchange_node_size(name: &str) -> egui::Vec2 {
    egui::vec2((name.chars().count() as f32 * 7.0 + 28.0).max(68.0), 50.0)
}

fn estimated_broker_node_size(host: &str) -> egui::Vec2 {
    let diameter = (host.chars().count() as f32 * 6.0 + 24.0).clamp(72.0, 124.0);
    egui::vec2(diameter, diameter)
}

fn apply_hierarchical_layout(
    nodes: &mut [Node],
    exchange_nodes: &mut [ExchangeNode],
    broker_nodes: &mut [BrokerNode],
    storage_nodes: &mut [StorageNode],
    edges: &[Edge],
    positions: &HashMap<String, (f32, f32)>,
    force: bool,
) -> bool {
    let node_count = nodes.len();
    let exchange_offset = node_count;
    let broker_offset = exchange_offset + exchange_nodes.len();
    let storage_offset = broker_offset + broker_nodes.len();
    let vertex_count = storage_offset + storage_nodes.len();
    if vertex_count == 0 {
        return false;
    }

    let mut directed_edges = Vec::new();
    for edge in edges {
        directed_edges.push((
            graph_endpoint_index(edge.start, exchange_offset, broker_offset),
            graph_endpoint_index(edge.end, exchange_offset, broker_offset),
        ));
    }
    for (storage_idx_offset, storage) in storage_nodes.iter().enumerate() {
        let storage_idx = storage_offset + storage_idx_offset;
        directed_edges.extend(storage.writers.iter().map(|link| (link.config_idx, storage_idx)));
        directed_edges.extend(storage.readers.iter().map(|link| (storage_idx, link.config_idx)));
    }
    let ranks = hierarchical_ranks(vertex_count, &directed_edges);
    let layers = hierarchical_layer_order(vertex_count, &ranks, &directed_edges);

    let sizes: Vec<egui::Vec2> = nodes
        .iter()
        .map(|node| estimated_config_node_size(&node.info))
        .chain(
            exchange_nodes
                .iter()
                .map(|exchange| estimated_exchange_node_size(&exchange.name)),
        )
        .chain(broker_nodes.iter().map(|broker| estimated_broker_node_size(&broker.host)))
        .chain(std::iter::repeat(egui::vec2(140.0, 64.0)).take(storage_nodes.len()))
        .collect();
    let layer_count = ranks.iter().copied().max().unwrap_or(0) + 1;
    let mut layer_heights = vec![0.0_f32; layer_count];
    for (idx, rank) in ranks.iter().enumerate() {
        layer_heights[*rank] = layer_heights[*rank].max(sizes[idx].y);
    }
    let mut layer_tops = vec![100.0_f32; layer_count];
    for rank in 1..layer_count {
        layer_tops[rank] = layer_tops[rank - 1] + layer_heights[rank - 1] + 90.0;
    }

    let mut ideal_positions = vec![egui::Pos2::ZERO; vertex_count];
    for rank in 0..layer_count {
        let mut x = 100.0;
        let y = layer_tops[rank] + layer_heights[rank] / 2.0;
        for &idx in &layers[rank] {
            ideal_positions[idx] = egui::pos2(x + sizes[idx].x / 2.0, y);
            x += sizes[idx].x + 60.0;
        }
    }

    let saved: Vec<bool> = nodes
        .iter()
        .map(|node| positions.contains_key(&config_position_key(&node.info)))
        .chain(
            exchange_nodes
                .iter()
                .map(|exchange| positions.contains_key(&format!("exchange:{}", exchange.name))),
        )
        .chain(
            broker_nodes
                .iter()
                .map(|broker| positions.contains_key(&format!("broker:{}", broker.host))),
        )
        .chain(
            storage_nodes
                .iter()
                .map(|storage| positions.contains_key(&format!("storage:{}", storage.path))),
        )
        .collect();

    let mut occupied: Vec<egui::Rect> = (0..vertex_count)
        .filter(|&idx| saved[idx] && !force)
        .map(|idx| {
            egui::Rect::from_center_size(
                current_vertex_position(idx, nodes, exchange_nodes, broker_nodes, storage_nodes),
                sizes[idx],
            )
        })
        .collect();

    let mut changed = false;
    for rank in 0..layer_count {
        let mut x_shift = 0.0;
        for idx in 0..vertex_count {
            if ranks[idx] != rank || (saved[idx] && !force) {
                continue;
            }
            let mut center = ideal_positions[idx] + egui::vec2(x_shift, 0.0);
            let mut bounds = egui::Rect::from_center_size(center, sizes[idx]);
            while occupied.iter().any(|rect| rect.intersects(bounds)) {
                let shift = sizes[idx].x + 60.0;
                x_shift += shift;
                center.x += shift;
                bounds = egui::Rect::from_center_size(center, sizes[idx]);
            }
            set_vertex_position(idx, center, nodes, exchange_nodes, broker_nodes, storage_nodes);
            occupied.push(bounds);
            changed = true;
        }
    }
    changed
}

fn hierarchical_layer_order(vertex_count: usize, ranks: &[usize], edges: &[(usize, usize)]) -> Vec<Vec<usize>> {
    let layer_count = ranks.iter().copied().max().unwrap_or(0) + 1;
    let mut layers = vec![Vec::new(); layer_count];
    for (node, &rank) in ranks.iter().enumerate() {
        layers[rank].push(node);
    }
    if layer_count < 2 {
        return layers;
    }

    let mut position_in_layer = vec![0usize; vertex_count];
    for layer in &layers {
        for (position, &node) in layer.iter().enumerate() {
            position_in_layer[node] = position;
        }
    }
    for _ in 0..8 {
        for layer_idx in 1..layer_count {
            reorder_layer_by_barycenter(&mut layers[layer_idx], &mut position_in_layer, ranks, edges, true);
        }
        if layer_count > 1 {
            for layer_idx in (0..layer_count - 1).rev() {
                reorder_layer_by_barycenter(&mut layers[layer_idx], &mut position_in_layer, ranks, edges, false);
            }
        }
    }
    layers
}

fn reorder_layer_by_barycenter(
    layer: &mut [usize],
    position_in_layer: &mut [usize],
    ranks: &[usize],
    edges: &[(usize, usize)],
    use_predecessors: bool,
) {
    let Some(&layer_rank) = layer.first().and_then(|&node| ranks.get(node)) else {
        return;
    };
    let mut order_keys = vec![None; ranks.len()];
    for &node in layer.iter() {
        let mut neighbors = Vec::new();
        for &(from, to) in edges {
            let neighbor = if use_predecessors && to == node && ranks[from] < layer_rank {
                Some(from)
            } else if !use_predecessors && from == node && ranks[to] > layer_rank {
                Some(to)
            } else {
                None
            };
            if let Some(neighbor) = neighbor {
                neighbors.push(position_in_layer[neighbor] as f32);
            }
        }
        if !neighbors.is_empty() {
            order_keys[node] = Some(neighbors.iter().sum::<f32>() / neighbors.len() as f32);
        }
    }

    layer.sort_by(|left, right| match (order_keys[*left], order_keys[*right]) {
        (Some(left), Some(right)) => left.partial_cmp(&right).unwrap_or(std::cmp::Ordering::Equal),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });
    for (position, &node) in layer.iter().enumerate() {
        position_in_layer[node] = position;
    }
}

fn current_vertex_position(
    index: usize,
    nodes: &[Node],
    exchange_nodes: &[ExchangeNode],
    broker_nodes: &[BrokerNode],
    storage_nodes: &[StorageNode],
) -> egui::Pos2 {
    if index < nodes.len() {
        nodes[index].pos
    } else if index < nodes.len() + exchange_nodes.len() {
        exchange_nodes[index - nodes.len()].pos
    } else if index < nodes.len() + exchange_nodes.len() + broker_nodes.len() {
        broker_nodes[index - nodes.len() - exchange_nodes.len()].pos
    } else {
        storage_nodes[index - nodes.len() - exchange_nodes.len() - broker_nodes.len()].pos
    }
}

fn set_vertex_position(
    index: usize,
    position: egui::Pos2,
    nodes: &mut [Node],
    exchange_nodes: &mut [ExchangeNode],
    broker_nodes: &mut [BrokerNode],
    storage_nodes: &mut [StorageNode],
) {
    if index < nodes.len() {
        nodes[index].pos = position;
    } else if index < nodes.len() + exchange_nodes.len() {
        exchange_nodes[index - nodes.len()].pos = position;
    } else if index < nodes.len() + exchange_nodes.len() + broker_nodes.len() {
        broker_nodes[index - nodes.len() - exchange_nodes.len()].pos = position;
    } else {
        storage_nodes[index - nodes.len() - exchange_nodes.len() - broker_nodes.len()].pos = position;
    }
}

fn graph_endpoint_index(endpoint: GraphEndpoint, exchange_offset: usize, broker_offset: usize) -> usize {
    match endpoint {
        GraphEndpoint::Config(index) => index,
        GraphEndpoint::Exchange(index) => exchange_offset + index,
        GraphEndpoint::Broker(index) => broker_offset + index,
    }
}

fn graph_endpoint_position(
    endpoint: GraphEndpoint,
    nodes: &[Node],
    exchange_nodes: &[ExchangeNode],
    broker_nodes: &[BrokerNode],
) -> egui::Pos2 {
    match endpoint {
        GraphEndpoint::Config(index) => nodes[index].pos,
        GraphEndpoint::Exchange(index) => exchange_nodes[index].pos,
        GraphEndpoint::Broker(index) => broker_nodes[index].pos,
    }
}

fn hierarchical_ranks(vertex_count: usize, edges: &[(usize, usize)]) -> Vec<usize> {
    use std::collections::VecDeque;

    let mut outgoing = vec![Vec::new(); vertex_count];
    let mut incoming = vec![Vec::new(); vertex_count];
    for &(from, to) in edges {
        if from < vertex_count && to < vertex_count {
            outgoing[from].push(to);
            incoming[to].push(from);
        }
    }

    let mut visited = vec![false; vertex_count];
    let mut finish_order = Vec::with_capacity(vertex_count);
    for start in 0..vertex_count {
        if visited[start] {
            continue;
        }
        visited[start] = true;
        let mut stack = vec![(start, 0usize)];
        while !stack.is_empty() {
            let last = stack.len() - 1;
            let node = stack[last].0;
            let next_edge = stack[last].1;
            if next_edge < outgoing[node].len() {
                let next = outgoing[node][next_edge];
                stack[last].1 += 1;
                if !visited[next] {
                    visited[next] = true;
                    stack.push((next, 0));
                }
            } else {
                finish_order.push(node);
                stack.pop();
            }
        }
    }

    let mut component = vec![usize::MAX; vertex_count];
    let mut component_count = 0;
    for &start in finish_order.iter().rev() {
        if component[start] != usize::MAX {
            continue;
        }
        component[start] = component_count;
        let mut stack = vec![start];
        while let Some(node) = stack.pop() {
            for &previous in &incoming[node] {
                if component[previous] == usize::MAX {
                    component[previous] = component_count;
                    stack.push(previous);
                }
            }
        }
        component_count += 1;
    }

    let mut component_edges = vec![HashSet::new(); component_count];
    let mut indegree = vec![0usize; component_count];
    for &(from, to) in edges {
        if from >= vertex_count || to >= vertex_count {
            continue;
        }
        let source_component = component[from];
        let target_component = component[to];
        if source_component != target_component && component_edges[source_component].insert(target_component) {
            indegree[target_component] += 1;
        }
    }

    let mut queue = VecDeque::new();
    for (idx, &degree) in indegree.iter().enumerate() {
        if degree == 0 {
            queue.push_back(idx);
        }
    }
    let mut component_ranks = vec![0usize; component_count];
    while let Some(source) = queue.pop_front() {
        for &target in &component_edges[source] {
            component_ranks[target] = component_ranks[target].max(component_ranks[source] + 1);
            indegree[target] -= 1;
            if indegree[target] == 0 {
                queue.push_back(target);
            }
        }
    }

    component.into_iter().map(|component| component_ranks[component]).collect()
}

fn should_read_post_base_dir(component: &str, is_configured: bool) -> bool {
    is_configured && matches!(component, "post" | "cpost" | "watch")
}

fn normalize_storage_path(directory: &str) -> String {
    use std::path::{Component, Path, PathBuf};

    if directory.starts_with("ssh://") && directory.contains("${") {
        return directory.to_string();
    }
    if let Ok(url) = url::Url::parse(directory) {
        if url.scheme() == "ssh" {
            return url.to_string();
        }
    }

    let unresolved_variable = directory.contains("${");
    let path = Path::new(directory);
    #[cfg(not(target_arch = "wasm32"))]
    let path = {
        let expanded = if directory == "~" || directory.starts_with("~/") {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .map(|home| if directory == "~" { home } else { home.join(&directory[2..]) })
                .unwrap_or_else(|| path.to_path_buf())
        } else {
            path.to_path_buf()
        };
        if expanded.is_absolute() || unresolved_variable {
            expanded
        } else {
            std::env::current_dir().unwrap_or_default().join(expanded)
        }
    };
    #[cfg(target_arch = "wasm32")]
    let path = path.to_path_buf();

    #[cfg(not(target_arch = "wasm32"))]
    let path = if unresolved_variable {
        path
    } else {
        path.canonicalize().unwrap_or(path)
    };

    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() && !path.is_absolute() {
                    normalized.push(component.as_os_str());
                }
            }
            _ => normalized.push(component.as_os_str()),
        }
    }
    normalized.to_string_lossy().into_owned()
}

fn qualify_remote_storage_path(namespace: &str, path: &str) -> String {
    let remote_path = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{}", path)
    };
    let qualified = format!("{}{}", namespace, remote_path);
    if qualified.contains("${") {
        return qualified;
    }
    url::Url::parse(&qualified).map(|url| url.to_string()).unwrap_or(qualified)
}

fn storage_protocol_label(setting: Option<(&str, &str)>) -> String {
    let Some((name, value)) = setting else {
        return default_file_protocol();
    };

    match url::Url::parse(value) {
        Ok(mut url) if url.scheme() != "file" => {
            let _ = url.set_password(None);
            format!("{} {}", name, url)
        }
        Ok(_) => default_file_protocol(),
        Err(_) if value.starts_with("file:") => default_file_protocol(),
        Err(_) if value.contains(':') => format!("{} {}", name, value),
        Err(_) => default_file_protocol(),
    }
}

fn post_base_url_prefix_label(value: &str) -> String {
    if value.starts_with("file:") {
        return "file:".to_string();
    }

    if let Ok(url) = url::Url::parse(value) {
        if let Some(host) = url.host_str() {
            let host = if host.contains(':') && !host.starts_with('[') {
                format!("[{}]", host)
            } else {
                host.to_string()
            };
            let user = if url.username().is_empty() {
                String::new()
            } else {
                format!("{}@", url.username())
            };
            let authority = url.port().map(|port| format!("{}:{}", host, port)).unwrap_or(host);
            return format!("{}://{}{} ...", url.scheme(), user, authority);
        }
        return "file:".to_string();
    }

    let Some((scheme, rest)) = value.split_once("://") else {
        return "file:".to_string();
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (userinfo, host) = authority.rsplit_once('@').unwrap_or(("", authority));
    if host.is_empty() {
        return "file:".to_string();
    }
    let user = userinfo.split(':').next().unwrap_or(userinfo);
    let user = if user.is_empty() {
        String::new()
    } else {
        format!("{}@", user)
    };
    format!("{}://{}{} ...", scheme, user, host)
}

fn broker_identity(broker: &crate::broker::Broker) -> String {
    let scheme = broker.url.scheme().to_ascii_lowercase();
    let host = broker.url.host_str().unwrap_or_default().to_ascii_lowercase();
    let host = if host.contains(':') { format!("[{}]", host) } else { host };
    let port = broker
        .url
        .port_or_known_default()
        .map(|port| port.to_string())
        .unwrap_or_default();
    format!("{}://{}:{}/{}", scheme, host, port, broker.vhost)
}

fn broker_identity_from_url(url: &url::Url) -> Option<String> {
    crate::broker::Broker::parse(url.as_str())
        .ok()
        .map(|broker| broker_identity(&broker))
}

fn broker_host_identity(identity: &str) -> Option<String> {
    url::Url::parse(identity).ok()?.host_str().map(str::to_ascii_lowercase)
}

fn external_broker_color() -> egui::Color32 {
    egui::Color32::from_rgb(170, 205, 215)
}

fn draw_storage_link(
    painter: &egui::Painter,
    start: egui::Pos2,
    end: egui::Pos2,
    zoom: f32,
    dotted: bool,
    color: egui::Color32,
) {
    let delta = end - start;
    if delta.length_sq() <= f32::EPSILON {
        return;
    }

    let direction = delta.normalized();
    let stroke = egui::Stroke::new(3.0 * zoom, color);
    if dotted {
        let length = delta.length();
        let dash_length = 4.0 * zoom;
        let gap_length = 4.0 * zoom;
        let mut distance = 0.0;
        while distance < length {
            let dash_end = (distance + dash_length).min(length);
            painter.line_segment([start + direction * distance, start + direction * dash_end], stroke);
            distance += dash_length + gap_length;
        }
    } else {
        painter.line_segment([start, end], stroke);
    }

    let tip = start + delta * 0.78;
    let base = tip - direction * (13.0 * zoom);
    let side = egui::vec2(-direction.y, direction.x) * (5.5 * zoom);
    painter.add(egui::Shape::convex_polygon(
        vec![tip, base + side, base - side],
        color,
        egui::Stroke::NONE,
    ));
}

fn storage_link_color(link: &StorageLink) -> egui::Color32 {
    if link.inferred && (link.protocol.starts_with("http://") || link.protocol.starts_with("https://")) {
        egui::Color32::from_rgb(45, 115, 220)
    } else {
        egui::Color32::BLACK
    }
}

fn place_edge_label(
    painter: &egui::Painter,
    text: &str,
    font: egui::FontId,
    color: egui::Color32,
    anchor: egui::Pos2,
    left_aligned: bool,
    zoom: f32,
    occupied: &mut Vec<egui::Rect>,
) {
    let galley = painter.layout_no_wrap(text.to_string(), font, color);
    let size = galley.size();
    let min_x = if left_aligned { anchor.x } else { anchor.x - size.x };
    let base_rect = egui::Rect::from_min_size(egui::pos2(min_x, anchor.y - size.y), size);
    let step = (size.y + 4.0 * zoom).max(10.0);
    let rect = find_non_overlapping_label_rect(base_rect, occupied, step);

    occupied.push(rect);
    painter.galley(rect.min, galley, color);
}

fn find_non_overlapping_label_rect(base: egui::Rect, occupied: &[egui::Rect], step: f32) -> egui::Rect {
    let mut lane = 0;
    loop {
        let offsets = if lane == 0 {
            [0.0, 0.0]
        } else {
            [-(lane as f32) * step, lane as f32 * step]
        };
        for offset in offsets {
            let shift = egui::vec2(0.0, offset);
            let candidate = egui::Rect::from_min_max(base.min + shift, base.max + shift);
            if !occupied.iter().any(|rect| rect.intersects(candidate)) {
                return candidate;
            }
        }
        lane += 1;
    }
}

impl eframe::App for MyApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        #[cfg(not(target_arch = "wasm32"))]
        let status_refresh_now = ctx.input(|i| i.time);
        #[cfg(not(target_arch = "wasm32"))]
        self.last_status_refresh_time.get_or_insert(status_refresh_now);

        let loaded = if let Ok(mut guard) = self.async_load_result.lock() {
            guard.take()
        } else {
            None
        };
        if let Some(res) = loaded {
            match res {
                Ok((path, content, name, comp, mode)) => {
                    let window_key = config_window_key(&path, mode);
                    let editor = OpenEditor {
                        window_key: window_key.clone(),
                        file_path: path.clone(),
                        content,
                        node_name: name,
                        node_component: comp,
                        mode,
                        log_lines: Vec::new(),
                        last_log_fetch_time: -100.0,
                        save_status: None,
                        is_open: true,
                    };
                    self.open_editors.insert(window_key.clone(), editor);
                    if mode == ConfigWindowMode::Show {
                        self.fetch_logs_for(&window_key, ctx);
                    }
                }
                Err(e) => {
                    self.save_status = Some(format!("Failed to read file: {}", e));
                }
            }
        }

        if let Ok(mut guard) = self.async_save_result.lock() {
            if let Some(res) = guard.take() {
                match res {
                    Ok(msg) => {
                        self.save_status = Some(msg);
                        self.needs_refresh = true;
                    }
                    Err(e) => {
                        self.save_status = Some(format!("Error saving/action: {}", e));
                        self.needs_refresh = true;
                    }
                }
            }
        }

        if let Ok(mut guard) = self.async_log_result.lock() {
            if let Some(res) = guard.take() {
                if let Ok((path, lines)) = res {
                    if let Some(ed) = self.open_editors.get_mut(&path) {
                        ed.log_lines = lines;
                    }
                }
            }
        }

        if ctx.input(|i| i.pointer.button_clicked(egui::PointerButton::Secondary)) {
            self.selected_configs.clear();
            self.selected_exchanges.clear();
            self.selected_brokers.clear();
            self.selected_storage.clear();
            self.selection_start = None;
            self.selection_rect = None;
            self.group_drag_active = false;
        }

        let mut save_layout = std::mem::take(&mut self.layout_needs_save);
        let mut config_window_requested = None;
        let mut group_drag_delta = None;
        let mut group_drag_finished = false;

        egui::CentralPanel::default().show(ctx, |ui| {
            let edge_text_color = if ui.visuals().dark_mode {
                egui::Color32::WHITE
            } else {
                egui::Color32::BLACK
            };

            ui.horizontal(|ui| {
                ui.heading("sr4p Node Graph View");
                if ui.button("Reset View").clicked() {
                    self.zoom = 1.0;
                    self.offset = egui::Vec2::ZERO;
                    save_layout = true;
                }
                if ui.button("Auto Layout").clicked() {
                    apply_hierarchical_layout(
                        &mut self.nodes,
                        &mut self.exchange_nodes,
                        &mut self.broker_nodes,
                        &mut self.storage_nodes,
                        &self.edges,
                        &HashMap::new(),
                        true,
                    );
                    save_layout = true;
                }
                let show_storage_response = ui
                    .checkbox(&mut self.show_storage, "Show Storage")
                    .on_hover_text("Hide storage cylinders and their vectors; keep broker/post_broker vectors visible");
                if show_storage_response.changed() {
                    save_layout = true;
                    if !self.show_storage {
                        self.selected_storage.clear();
                    }
                }
                ui.label(if self.show_storage {
                    "Left-drag selects; drag selection to move; right-click clears; middle-drag pans."
                } else {
                    "Storage hidden; broker vectors remain. Right-click clears; middle-drag pans."
                });

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let config_dir = crate::config::paths::get_user_config_dir();
                    ui.label(
                        egui::RichText::new(format!("Config Dir: {}", config_dir.display())).color(egui::Color32::DARK_GRAY),
                    );
                });
            });

            #[cfg(not(target_arch = "wasm32"))]
            ui.horizontal(|ui| {
                ui.label("Status refresh:");
                let old_interval = self.status_refresh_interval_secs;
                let selected_text = if old_interval == 0 {
                    "Off".to_string()
                } else {
                    format!("{} s", old_interval)
                };
                egui::ComboBox::from_id_source("status_refresh_interval")
                    .selected_text(selected_text)
                    .show_ui(ui, |ui| {
                        for interval in STATUS_REFRESH_INTERVAL_CHOICES {
                            let label = if interval == 0 {
                                "Off".to_string()
                            } else {
                                format!("{} s", interval)
                            };
                            ui.selectable_value(&mut self.status_refresh_interval_secs, interval, label);
                        }
                    });
                if self.status_refresh_interval_secs != old_interval {
                    self.last_status_refresh_time = Some(status_refresh_now);
                    save_layout = true;
                }

                if self.status_refresh_interval_secs == 0 {
                    ui.label("Automatic status refresh is off");
                } else {
                    let elapsed = (status_refresh_now - self.last_status_refresh_time.unwrap_or(status_refresh_now)).max(0.0);
                    let remaining = (self.status_refresh_interval_secs as f64 - elapsed).ceil().max(0.0) as u32;
                    ui.label(format!("Next refresh in {} s", remaining));
                }
            });

            let (response, painter) = ui.allocate_painter(ui.available_size(), egui::Sense::click_and_drag());

            // Left-dragging the background creates a selection rectangle.
            if response.drag_started_by(egui::PointerButton::Primary) {
                self.selection_start = response.interact_pointer_pos();
                self.selection_rect = None;
                self.group_drag_active = false;
            }
            if response.dragged_by(egui::PointerButton::Primary) {
                if let (Some(start), Some(pointer)) = (self.selection_start, response.interact_pointer_pos()) {
                    self.selection_rect = Some(egui::Rect::from_two_pos(start, pointer));
                }
            }

            let (middle_down, middle_released, pointer_delta) = ctx.input(|i| {
                (
                    i.pointer.button_down(egui::PointerButton::Middle),
                    i.pointer.button_released(egui::PointerButton::Middle),
                    i.pointer.delta(),
                )
            });
            if response.hovered() && middle_down {
                self.middle_pan_active = true;
            }
            if self.middle_pan_active && middle_down {
                self.offset += pointer_delta;
            }
            if self.middle_pan_active && middle_released {
                self.middle_pan_active = false;
                save_layout = true;
            }

            // Handle zooming only when hovering over the graph background panel
            if response.hovered() {
                let scroll_delta = ctx.input(|i| i.smooth_scroll_delta.y);
                if scroll_delta != 0.0 {
                    let zoom_factor = (scroll_delta * 0.001).exp();
                    self.zoom *= zoom_factor;
                    save_layout = true;
                }
            }

            let to_screen = |pos: egui::Pos2| (pos.to_vec2() * self.zoom + self.offset).to_pos2();

            // Draw the exchange-mediated message flow.
            for edge in &self.edges {
                let start = to_screen(graph_endpoint_position(
                    edge.start,
                    &self.nodes,
                    &self.exchange_nodes,
                    &self.broker_nodes,
                ));
                let end = to_screen(graph_endpoint_position(
                    edge.end,
                    &self.nodes,
                    &self.exchange_nodes,
                    &self.broker_nodes,
                ));
                painter.line_segment(
                    [start, end],
                    egui::Stroke::new(3.0 * self.zoom, egui::Color32::from_rgb(25, 150, 65)),
                );
                if start != end {
                    let dir = (end - start).normalized();
                    let tip = start + (end - start) * 0.6;
                    let arrow_len = 17.0 * self.zoom;
                    let base = tip - dir * arrow_len;
                    let side = egui::vec2(-dir.y, dir.x) * (8.0 * self.zoom);
                    painter.add(egui::Shape::convex_polygon(
                        vec![tip, base + side, base - side],
                        egui::Color32::from_rgb(25, 150, 65),
                        egui::Stroke::NONE,
                    ));
                }
            }

            let mut occupied_label_rects = Vec::new();
            if self.show_storage {
                for storage in &self.storage_nodes {
                    let storage_pos = to_screen(storage.pos);
                    for link in &storage.writers {
                        let config_pos = to_screen(self.nodes[link.config_idx].pos);
                        draw_storage_link(
                            &painter,
                            config_pos,
                            storage_pos,
                            self.zoom,
                            link.inferred,
                            storage_link_color(link),
                        );
                    }
                    for link in &storage.readers {
                        let config_pos = to_screen(self.nodes[link.config_idx].pos);
                        draw_storage_link(
                            &painter,
                            storage_pos,
                            config_pos,
                            self.zoom,
                            link.inferred,
                            storage_link_color(link),
                        );
                    }
                }
            }

            for (group_path, group_rect) in config_group_frames(&self.nodes, self.zoom, self.offset) {
                let depth = group_path.matches('/').count();
                let fill_alpha = (12_i32 + depth as i32 * 3).min(24) as u8;
                let stroke_alpha = (150_i32 - depth as i32 * 20).max(70) as u8;
                let rounding = egui::Rounding::same(6.0 * self.zoom);
                painter.rect_filled(
                    group_rect,
                    rounding,
                    egui::Color32::from_rgba_unmultiplied(60, 120, 155, fill_alpha),
                );
                painter.rect_stroke(
                    group_rect,
                    rounding,
                    egui::Stroke::new(
                        1.5 * self.zoom,
                        egui::Color32::from_rgba_unmultiplied(50, 95, 125, stroke_alpha),
                    ),
                );
                let display_group = if group_path.is_empty() {
                    "default"
                } else {
                    group_path.as_str()
                };
                painter.text(
                    group_rect.left_top() + egui::vec2(8.0 * self.zoom, 5.0 * self.zoom),
                    egui::Align2::LEFT_TOP,
                    display_group,
                    egui::FontId::proportional(11.0 * self.zoom),
                    edge_text_color,
                );
            }

            // Draw nodes
            let mut config_rects = Vec::new();
            let mut exchange_rects = Vec::new();
            let mut broker_rects = Vec::new();
            let mut storage_rects = Vec::new();
            for node in &mut self.nodes {
                let screen_pos = to_screen(node.pos);

                let font_id_name = egui::FontId::proportional(14.0 * self.zoom);
                let font_id_comp = egui::FontId::proportional(10.0 * self.zoom);

                let name_galley = painter.layout_no_wrap(node.info.name.clone(), font_id_name.clone(), egui::Color32::BLACK);

                let comp_galley = painter.layout_no_wrap(
                    node.info.component.clone(),
                    font_id_comp.clone(),
                    egui::Color32::from_gray(50),
                );

                let padding = egui::vec2(15.0 * self.zoom, 10.0 * self.zoom);
                let text_width = name_galley.size().x.max(comp_galley.size().x);
                let text_height = name_galley.size().y + comp_galley.size().y + (5.0 * self.zoom);

                let rect_size = egui::vec2(text_width, text_height) + padding * 2.0;
                let rect = egui::Rect::from_center_size(screen_pos, rect_size);
                let rounding = 5.0 * self.zoom;
                let config_key = node.info.file_path.clone();
                config_rects.push((config_key.clone(), rect));

                let node_id = ui.id().with(&node.info.file_path);
                let node_resp = ui.interact(rect, node_id, egui::Sense::click_and_drag());

                node_resp.context_menu(|ui| {
                    if ui.button("Edit").clicked() {
                        config_window_requested = Some((
                            node.info.file_path.clone(),
                            node.info.name.clone(),
                            node.info.component.clone(),
                            ConfigWindowMode::Edit,
                        ));
                        ui.close_menu();
                    }
                    if ui.button("Show").clicked() {
                        config_window_requested = Some((
                            node.info.file_path.clone(),
                            node.info.name.clone(),
                            node.info.component.clone(),
                            ConfigWindowMode::Show,
                        ));
                        ui.close_menu();
                    }
                    ui.separator();

                    let actions = ["start", "stop", "enable", "disable", "cleanup", "remove"];
                    for action in actions {
                        if ui.button(action).clicked() {
                            let _path = node.info.file_path.clone();
                            let _backend = self.backend.clone();
                            let _action = action.to_string();

                            #[cfg(not(target_arch = "wasm32"))]
                            {
                                match pollster::block_on(_backend.execute_action(&_action, &_path)) {
                                    Ok(output) => {
                                        self.save_status = Some(format!("{} completed: {}", _action, output));
                                        self.needs_refresh = true;
                                    }
                                    Err(e) => {
                                        self.save_status = Some(format!("Error running {}: {}", _action, e));
                                        self.needs_refresh = true;
                                    }
                                }
                            }

                            #[cfg(target_arch = "wasm32")]
                            {
                                self.save_status = Some(format!("Running {}...", _action));
                                let saver = self.async_save_result.clone();
                                let ctx_clone = ctx.clone();
                                wasm_bindgen_futures::spawn_local(async move {
                                    let res = _backend.execute_action(&_action, &_path).await;
                                    if let Ok(mut guard) = saver.lock() {
                                        *guard = Some(res.map(|out| format!("{} completed: {}", _action, out)));
                                    }
                                    ctx_clone.request_repaint();
                                });
                            }
                            ui.close_menu();
                        }
                    }
                });

                if node_resp.drag_started() {
                    self.group_drag_active = self.selected_configs.contains(&config_key);
                }

                if node_resp.dragged() {
                    let delta = node_resp.drag_delta() / self.zoom;
                    if self.group_drag_active {
                        group_drag_delta.get_or_insert(delta);
                    } else {
                        node.pos += delta;
                    }
                }

                if node_resp.drag_stopped() {
                    save_layout = true;
                    group_drag_finished |= self.group_drag_active;
                }

                if node_resp.clicked() {
                    config_window_requested = Some((
                        node.info.file_path.clone(),
                        node.info.name.clone(),
                        node.info.component.clone(),
                        ConfigWindowMode::Show,
                    ));
                }

                painter.rect_filled(rect, rounding, node.color);
                if self.selected_configs.contains(&config_key) {
                    painter.rect_stroke(
                        rect.expand(3.0 * self.zoom),
                        rounding + 3.0 * self.zoom,
                        egui::Stroke::new(3.0 * self.zoom, egui::Color32::from_rgb(255, 190, 40)),
                    );
                } else if node_resp.hovered() {
                    painter.rect_stroke(
                        rect.expand(2.0 * self.zoom),
                        rounding + 2.0 * self.zoom,
                        egui::Stroke::new(2.0 * self.zoom, egui::Color32::WHITE),
                    );
                } else {
                    painter.rect_stroke(
                        rect,
                        rounding,
                        egui::Stroke::new(1.0 * self.zoom, egui::Color32::from_gray(100)),
                    );
                }

                painter.text(
                    screen_pos - egui::vec2(0.0, comp_galley.size().y / 2.0 + (2.0 * self.zoom)),
                    egui::Align2::CENTER_CENTER,
                    &node.info.name,
                    font_id_name,
                    egui::Color32::BLACK,
                );

                painter.text(
                    screen_pos + egui::vec2(0.0, name_galley.size().y / 2.0 + (2.0 * self.zoom)),
                    egui::Align2::CENTER_CENTER,
                    &node.info.component,
                    font_id_comp,
                    egui::Color32::from_gray(50),
                );

                if node_resp.hovered() {
                    egui::show_tooltip(ctx, node_id.with("tooltip"), |ui| {
                        ui.label(format!("Component: {}", node.info.component));
                        ui.label(format!("State: {}", node.info.state));
                        ui.label(format!("Publishes to: {:?}", node.info.publisher_links));
                        ui.label(format!("Subscribes from: {:?}", node.info.subscription_links));
                    });
                }
            }

            for exchange in &mut self.exchange_nodes {
                let screen_pos = to_screen(exchange.pos);
                let exchange_size = estimated_exchange_node_size(&exchange.name) * self.zoom;
                let half_size = exchange_size * 0.5;
                let rect = egui::Rect::from_center_size(screen_pos, half_size * 2.0);
                exchange_rects.push((exchange.name.clone(), rect));
                let response = ui.interact(
                    rect,
                    ui.id().with(("exchange", &exchange.name)),
                    egui::Sense::click_and_drag(),
                );
                if response.drag_started() {
                    self.group_drag_active = self.selected_exchanges.contains(&exchange.name);
                }
                if response.dragged() {
                    let delta = response.drag_delta() / self.zoom;
                    if self.group_drag_active {
                        group_drag_delta.get_or_insert(delta);
                    } else {
                        exchange.pos += delta;
                    }
                }
                if response.drag_stopped() {
                    save_layout = true;
                    group_drag_finished |= self.group_drag_active;
                }

                let points = vec![
                    screen_pos + egui::vec2(0.0, -half_size.y),
                    screen_pos + egui::vec2(half_size.x, 0.0),
                    screen_pos + egui::vec2(0.0, half_size.y),
                    screen_pos + egui::vec2(-half_size.x, 0.0),
                ];
                let is_selected = self.selected_exchanges.contains(&exchange.name);
                let outline = if is_selected {
                    egui::Stroke::new(3.0 * self.zoom, egui::Color32::from_rgb(255, 190, 40))
                } else if response.hovered() {
                    egui::Stroke::new(2.0 * self.zoom, egui::Color32::WHITE)
                } else if exchange.external_broker {
                    egui::Stroke::new(1.5 * self.zoom, egui::Color32::from_rgb(50, 90, 110))
                } else {
                    egui::Stroke::new(1.5 * self.zoom, egui::Color32::from_rgb(115, 95, 155))
                };
                painter.add(egui::Shape::convex_polygon(
                    points,
                    if exchange.external_broker {
                        external_broker_color()
                    } else {
                        egui::Color32::from_rgb(190, 165, 225)
                    },
                    outline,
                ));
                painter.text(
                    screen_pos,
                    egui::Align2::CENTER_CENTER,
                    &exchange.name,
                    egui::FontId::proportional(11.0 * self.zoom),
                    egui::Color32::BLACK,
                );
                if response.hovered() {
                    egui::show_tooltip(ctx, response.id.with("exchange_name"), |ui| {
                        ui.label(format!("Exchange: {}", exchange.name));
                    });
                }
            }

            for broker in &mut self.broker_nodes {
                let screen_pos = to_screen(broker.pos);
                let size = estimated_broker_node_size(&broker.host) * self.zoom;
                let rect = egui::Rect::from_center_size(screen_pos, size);
                broker_rects.push((broker.host.clone(), rect));
                let response = ui.interact(rect, ui.id().with(("broker", &broker.host)), egui::Sense::click_and_drag());
                if response.drag_started() {
                    self.group_drag_active = self.selected_brokers.contains(&broker.host);
                }
                if response.dragged() {
                    let delta = response.drag_delta() / self.zoom;
                    if self.group_drag_active {
                        group_drag_delta.get_or_insert(delta);
                    } else {
                        broker.pos += delta;
                    }
                }
                if response.drag_stopped() {
                    save_layout = true;
                    group_drag_finished |= self.group_drag_active;
                }

                let is_selected = self.selected_brokers.contains(&broker.host);
                let outline = if is_selected {
                    egui::Stroke::new(3.0 * self.zoom, egui::Color32::from_rgb(255, 190, 40))
                } else if response.hovered() {
                    egui::Stroke::new(2.0 * self.zoom, egui::Color32::WHITE)
                } else {
                    egui::Stroke::new(1.5 * self.zoom, egui::Color32::from_rgb(50, 90, 110))
                };
                let radius = size.x / 2.0;
                painter.circle_filled(screen_pos, radius, external_broker_color());
                painter.circle_stroke(screen_pos, radius, outline);
                painter.text(
                    screen_pos,
                    egui::Align2::CENTER_CENTER,
                    &broker.host,
                    egui::FontId::proportional(9.0 * self.zoom),
                    egui::Color32::BLACK,
                );
                if response.hovered() {
                    egui::show_tooltip(ctx, response.id.with("broker_host"), |ui| {
                        ui.label(format!("Broker host: {}", broker.host));
                        ui.label("Different from the configured admin/feeder broker host");
                    });
                }
            }

            if self.show_storage {
                // Draw shared storage locations as cylinders.
                for storage in &mut self.storage_nodes {
                    let screen_pos = to_screen(storage.pos);
                    let size = egui::vec2(140.0 * self.zoom, 64.0 * self.zoom);
                    let rect = egui::Rect::from_center_size(screen_pos, size);
                    let storage_key = storage.path.clone();
                    storage_rects.push((storage_key.clone(), rect));
                    let response = ui.interact(
                        rect.expand(5.0 * self.zoom),
                        ui.id().with(("storage", &storage_key)),
                        egui::Sense::click_and_drag(),
                    );
                    if response.drag_started() {
                        self.group_drag_active = self.selected_storage.contains(&storage_key);
                    }
                    if response.dragged() {
                        let delta = response.drag_delta() / self.zoom;
                        if self.group_drag_active {
                            group_drag_delta.get_or_insert(delta);
                        } else {
                            storage.pos += delta;
                        }
                    }
                    if response.drag_stopped() {
                        save_layout = true;
                        group_drag_finished |= self.group_drag_active;
                    }

                    let body_color = egui::Color32::from_rgb(105, 155, 180);
                    let is_selected = self.selected_storage.contains(&storage_key);
                    let outline = if is_selected {
                        egui::Stroke::new(3.0 * self.zoom, egui::Color32::from_rgb(255, 190, 40))
                    } else {
                        egui::Stroke::new(1.5 * self.zoom, egui::Color32::from_rgb(55, 85, 105))
                    };
                    let body = egui::Rect::from_min_max(
                        screen_pos + egui::vec2(-size.x / 2.0, -size.y * 0.28),
                        screen_pos + egui::vec2(size.x / 2.0, size.y * 0.28),
                    );
                    painter.rect_filled(body, 0.0, body_color);
                    painter.rect_stroke(body, 0.0, outline);
                    painter.add(egui::Shape::ellipse_filled(
                        screen_pos + egui::vec2(0.0, size.y * 0.28),
                        egui::vec2(size.x / 2.0, size.y * 0.22),
                        body_color,
                    ));
                    painter.add(egui::Shape::ellipse_stroke(
                        screen_pos + egui::vec2(0.0, size.y * 0.28),
                        egui::vec2(size.x / 2.0, size.y * 0.22),
                        outline,
                    ));
                    painter.add(egui::Shape::ellipse_filled(
                        screen_pos + egui::vec2(0.0, -size.y * 0.28),
                        egui::vec2(size.x / 2.0, size.y * 0.22),
                        egui::Color32::from_rgb(145, 190, 210),
                    ));
                    painter.add(egui::Shape::ellipse_stroke(
                        screen_pos + egui::vec2(0.0, -size.y * 0.28),
                        egui::vec2(size.x / 2.0, size.y * 0.22),
                        outline,
                    ));

                    let display_name = std::path::Path::new(&storage.path)
                        .file_name()
                        .and_then(|name| name.to_str())
                        .filter(|name| !name.is_empty())
                        .unwrap_or(&storage.path);
                    painter.text(
                        screen_pos,
                        egui::Align2::CENTER_CENTER,
                        display_name,
                        egui::FontId::proportional(11.0 * self.zoom),
                        egui::Color32::BLACK,
                    );
                    if response.hovered() {
                        egui::show_tooltip(ctx, response.id.with("storage_path"), |ui| {
                            ui.label(format!("Directory: {}", storage.path));
                            ui.label(format!("Read by {} config(s)", storage.readers.len()));
                            ui.label(format!("Written by {} config(s)", storage.writers.len()));
                        });
                    }
                }

                // Label storage vectors without interfering with the green flow labels.
                let storage_label_font = egui::FontId::proportional(10.0 * self.zoom);
                for storage in &self.storage_nodes {
                    let storage_pos = to_screen(storage.pos);
                    for link in &storage.writers {
                        let config_pos = to_screen(self.nodes[link.config_idx].pos);
                        let delta = storage_pos - config_pos;
                        place_edge_label(
                            &painter,
                            &link.protocol,
                            storage_label_font.clone(),
                            edge_text_color,
                            config_pos + delta * 0.5 + egui::vec2(0.0, -4.0 * self.zoom),
                            delta.x >= 0.0,
                            self.zoom,
                            &mut occupied_label_rects,
                        );
                    }
                    for link in &storage.readers {
                        let config_pos = to_screen(self.nodes[link.config_idx].pos);
                        let delta = config_pos - storage_pos;
                        place_edge_label(
                            &painter,
                            &link.protocol,
                            storage_label_font.clone(),
                            edge_text_color,
                            storage_pos + delta * 0.5 + egui::vec2(0.0, -4.0 * self.zoom),
                            delta.x >= 0.0,
                            self.zoom,
                            &mut occupied_label_rects,
                        );
                    }
                }
            }

            if response.drag_stopped_by(egui::PointerButton::Primary) && self.selection_start.is_some() {
                if let (Some(start), Some(pointer)) = (self.selection_start, response.interact_pointer_pos()) {
                    self.selection_rect = Some(egui::Rect::from_two_pos(start, pointer));
                }
                if let Some(selection) = self.selection_rect {
                    self.selected_configs = config_rects
                        .iter()
                        .filter(|(_, rect)| selection.contains(rect.center()))
                        .map(|(key, _)| key.clone())
                        .collect();
                    self.selected_exchanges = exchange_rects
                        .iter()
                        .filter(|(_, rect)| selection.contains(rect.center()))
                        .map(|(key, _)| key.clone())
                        .collect();
                    self.selected_brokers = broker_rects
                        .iter()
                        .filter(|(_, rect)| selection.contains(rect.center()))
                        .map(|(key, _)| key.clone())
                        .collect();
                    self.selected_storage = storage_rects
                        .iter()
                        .filter(|(_, rect)| selection.contains(rect.center()))
                        .map(|(key, _)| key.clone())
                        .collect();
                }
                self.selection_start = None;
                self.selection_rect = None;
            }

            if let Some(selection) = self.selection_rect {
                painter.rect_filled(selection, 0.0, egui::Color32::from_rgba_unmultiplied(55, 125, 220, 32));
                painter.rect_stroke(
                    selection,
                    0.0,
                    egui::Stroke::new(1.5_f32, egui::Color32::from_rgb(55, 125, 220)),
                );
            }

            // Draw topic labels regardless of the storage visibility setting.
            for edge in &self.edges {
                let start = to_screen(graph_endpoint_position(
                    edge.start,
                    &self.nodes,
                    &self.exchange_nodes,
                    &self.broker_nodes,
                ));
                let end = to_screen(graph_endpoint_position(
                    edge.end,
                    &self.nodes,
                    &self.exchange_nodes,
                    &self.broker_nodes,
                ));
                if start != end {
                    let dir = (end - start).normalized();
                    let label_font = egui::FontId::proportional(11.0 * self.zoom);
                    if !edge.label.is_empty() {
                        place_edge_label(
                            &painter,
                            &edge.label,
                            label_font,
                            edge_text_color,
                            start + (end - start) * 0.72 + egui::vec2(0.0, -4.0 * self.zoom),
                            dir.x <= 0.0,
                            self.zoom,
                            &mut occupied_label_rects,
                        );
                    }
                }
            }

            draw_status_legend(&painter, response.rect, edge_text_color, ui.visuals());
        });

        if let Some(delta) = group_drag_delta {
            for node in &mut self.nodes {
                if self.selected_configs.contains(&node.info.file_path) {
                    node.pos += delta;
                }
            }
            for storage in &mut self.storage_nodes {
                if self.selected_storage.contains(&storage.path) {
                    storage.pos += delta;
                }
            }
            for exchange in &mut self.exchange_nodes {
                if self.selected_exchanges.contains(&exchange.name) {
                    exchange.pos += delta;
                }
            }
            for broker in &mut self.broker_nodes {
                if self.selected_brokers.contains(&broker.host) {
                    broker.pos += delta;
                }
            }
        }
        if group_drag_finished {
            self.group_drag_active = false;
            save_layout = true;
        }

        if let Some((path, name, component, mode)) = config_window_requested {
            self.open_config_window(path, name, component, mode, ctx);
        }

        if save_layout {
            let mut positions = HashMap::new();
            for node in &self.nodes {
                positions.insert(config_position_key(&node.info), (node.pos.x, node.pos.y));
            }
            for exchange in &self.exchange_nodes {
                positions.insert(format!("exchange:{}", exchange.name), (exchange.pos.x, exchange.pos.y));
            }
            for broker in &self.broker_nodes {
                positions.insert(format!("broker:{}", broker.host), (broker.pos.x, broker.pos.y));
            }
            for storage in &self.storage_nodes {
                positions.insert(format!("storage:{}", storage.path), (storage.pos.x, storage.pos.y));
            }
            positions.insert(
                SHOW_STORAGE_POSITION_KEY.to_string(),
                (if self.show_storage { 1.0 } else { 0.0 }, 0.0),
            );
            positions.insert(GRAPH_VIEW_OFFSET_KEY.to_string(), (self.offset.x, self.offset.y));
            positions.insert(GRAPH_VIEW_ZOOM_KEY.to_string(), (self.zoom, 0.0));
            positions.insert(
                HIERARCHICAL_LAYOUT_VERSION_KEY.to_string(),
                (HIERARCHICAL_LAYOUT_VERSION, 0.0),
            );
            positions.insert(
                STATUS_REFRESH_INTERVAL_KEY.to_string(),
                (self.status_refresh_interval_secs as f32, 0.0),
            );
            let _backend = self.backend.clone();

            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = pollster::block_on(_backend.save_positions(positions));
            }

            #[cfg(target_arch = "wasm32")]
            {
                wasm_bindgen_futures::spawn_local(async move {
                    let _ = _backend.save_positions(positions).await;
                });
            }
        }

        let now_time = ctx.input(|i| i.time);
        let mut paths_to_fetch = Vec::new();
        let mut any_running = false;

        for (path, editor) in &mut self.open_editors {
            if !editor.is_open || editor.mode != ConfigWindowMode::Show {
                continue;
            }
            let is_running = self.nodes.iter().any(|n| {
                n.info.name == editor.node_name
                    && matches!(n.info.state.as_str(), "run" | "running" | "standby" | "wVip" | "waitVip")
            });
            if is_running {
                any_running = true;
            }

            if editor.last_log_fetch_time < 0.0 || (is_running && now_time - editor.last_log_fetch_time >= 0.5) {
                editor.last_log_fetch_time = now_time;
                paths_to_fetch.push(path.clone());
            }
        }

        for path in paths_to_fetch {
            self.fetch_logs_for(&path, ctx);
        }

        #[cfg(not(target_arch = "wasm32"))]
        let automatic_status_refresh_due = self.status_refresh_interval_secs > 0
            && status_refresh_now - self.last_status_refresh_time.unwrap_or(status_refresh_now)
                >= self.status_refresh_interval_secs as f64;

        if any_running {
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }

        let open_show_paths: HashSet<String> = self
            .open_editors
            .values()
            .filter(|editor| editor.is_open && editor.mode == ConfigWindowMode::Show)
            .map(|editor| editor.file_path.clone())
            .collect();
        #[cfg(not(target_arch = "wasm32"))]
        let mut show_refresh_requested = None;

        for (_path, editor) in &mut self.open_editors {
            if !editor.is_open {
                continue;
            }
            let is_running = self
                .nodes
                .iter()
                .any(|n| n.info.name == editor.node_name && (n.info.state == "run" || n.info.state == "wVip"));

            let mut is_open = editor.is_open;
            let title = match editor.mode {
                ConfigWindowMode::Edit => format!("Editing: {}", editor.node_name),
                ConfigWindowMode::Show => format!("Resolved configuration: {}", editor.node_name),
            };
            egui::Window::new(title)
                .id(egui::Id::new(&editor.window_key))
                .open(&mut is_open)
                .constrain(false)
                .resizable(true)
                .default_size(if editor.mode == ConfigWindowMode::Edit {
                    [700.0, 700.0]
                } else {
                    [700.0, 550.0]
                })
                .show(ctx, |ui| {
                    ui.horizontal(|ui| {
                        if editor.mode == ConfigWindowMode::Edit && ui.button("Save").clicked() {
                            let path_str = editor.file_path.clone();
                            let content_str = editor.content.clone();
                            let backend = self.backend.clone();

                            #[cfg(not(target_arch = "wasm32"))]
                            {
                                match pollster::block_on(backend.write_file(&path_str, &content_str)) {
                                    Err(e) => {
                                        editor.save_status = Some(format!("Error saving: {}", e));
                                    }
                                    Ok(()) => {
                                        editor.save_status = Some("Saved successfully!".to_string());
                                        if open_show_paths.contains(&path_str) {
                                            show_refresh_requested = Some((
                                                path_str.clone(),
                                                editor.node_name.clone(),
                                                editor.node_component.clone(),
                                            ));
                                        }
                                    }
                                }
                            }

                            #[cfg(target_arch = "wasm32")]
                            {
                                editor.save_status = Some("Saving...".to_string());
                                let saver = self.async_save_result.clone();
                                let loader = self.async_load_result.clone();
                                let ctx_clone = ctx.clone();
                                let refresh_show = open_show_paths.contains(&path_str);
                                let show_path = path_str.clone();
                                let show_name = editor.node_name.clone();
                                let show_component = editor.node_component.clone();
                                wasm_bindgen_futures::spawn_local(async move {
                                    let res = backend.write_file(&path_str, &content_str).await;
                                    if refresh_show && res.is_ok() {
                                        let show_res = backend.execute_action("show", &show_path).await;
                                        if let Ok(mut guard) = loader.lock() {
                                            *guard = Some(show_res.map(|content| {
                                                (show_path, content, show_name, show_component, ConfigWindowMode::Show)
                                            }));
                                        }
                                    }
                                    if let Ok(mut guard) = saver.lock() {
                                        *guard = Some(res.map(|_| "Saved successfully!".to_string()));
                                    }
                                    ctx_clone.request_repaint();
                                });
                            }
                        }
                        if ui.button("Close").clicked() {
                            editor.is_open = false;
                        }
                        ui.label(egui::RichText::new(format!("File: {}", editor.file_path)).color(egui::Color32::DARK_GRAY));
                        if let Some(status) = &editor.save_status {
                            ui.label(status);
                        }
                    });
                    ui.separator();

                    let total_height = ui.available_height();
                    let pane_height = ((total_height - 60.0) / 2.0).max(120.0);

                    let editable = editor.mode == ConfigWindowMode::Edit;
                    let pane_title = if editable {
                        "Configuration File:"
                    } else {
                        "Resolved Configuration:"
                    };
                    ui.label(egui::RichText::new(pane_title).strong());
                    egui::ScrollArea::vertical()
                        .id_source(format!("config_editor_scroll_{}", editor.window_key))
                        .max_height(if editable { total_height } else { pane_height })
                        .show(ui, |ui| {
                            ui.add(
                                egui::TextEdit::multiline(&mut editor.content)
                                    .font(egui::TextStyle::Monospace)
                                    .desired_width(f32::INFINITY)
                                    .interactive(editable),
                            );
                        });

                    if editor.mode == ConfigWindowMode::Show {
                        ui.separator();

                        // The resolved view keeps the live log in its lower pane.
                        ui.horizontal(|ui| {
                            ui.label(egui::RichText::new("Log Output (tail -f):").strong());
                            if is_running {
                                ui.label(egui::RichText::new("● Running").color(egui::Color32::GREEN));
                            } else {
                                ui.label(egui::RichText::new("Stopped").color(egui::Color32::GRAY));
                            }
                            if ui.button("Refresh Log").clicked() {
                                editor.last_log_fetch_time = -100.0;
                            }
                        });

                        egui::ScrollArea::vertical()
                            .id_source(format!("log_tail_scroll_{}", editor.window_key))
                            .stick_to_bottom(true)
                            .max_height(pane_height)
                            .show(ui, |ui| {
                                if editor.log_lines.is_empty() {
                                    ui.label(egui::RichText::new("(No log content)").italics().color(egui::Color32::GRAY));
                                } else {
                                    let mut log_str = editor.log_lines.join("\n");
                                    ui.add(
                                        egui::TextEdit::multiline(&mut log_str)
                                            .font(egui::TextStyle::Monospace)
                                            .desired_width(f32::INFINITY)
                                            .interactive(false),
                                    );
                                }
                            });
                    }
                });

            editor.is_open = is_open;
        }

        self.open_editors.retain(|_, ed| ed.is_open);

        #[cfg(not(target_arch = "wasm32"))]
        if let Some((path, name, component)) = show_refresh_requested {
            let show_key = config_window_key(&path, ConfigWindowMode::Show);
            if self.open_editors.get(&show_key).map(|editor| editor.is_open).unwrap_or(false) {
                self.open_config_window(path, name, component, ConfigWindowMode::Show, ctx);
            }
        }

        if self.needs_refresh {
            self.needs_refresh = false;
            let backend = self.backend.clone();

            #[cfg(not(target_arch = "wasm32"))]
            {
                let configs = pollster::block_on(backend.load_configs());
                let positions = pollster::block_on(backend.load_positions());
                self.build_graph(configs, positions);
                self.last_status_refresh_time = Some(status_refresh_now);
            }

            // For WASM we'd need another async_refresh_result mechanism.
            // Leaving unimplemented for WASM as per user request scope, but keeping the placeholder.
            #[cfg(target_arch = "wasm32")]
            {
                // Web refresh not fully implemented in this turn.
            }
        } else {
            #[cfg(not(target_arch = "wasm32"))]
            if automatic_status_refresh_due {
                self.last_status_refresh_time = Some(status_refresh_now);
                let configs = pollster::block_on(self.backend.load_configs());
                self.update_node_states(configs);
            }
        }

        #[cfg(not(target_arch = "wasm32"))]
        if self.status_refresh_interval_secs > 0 {
            ctx.request_repaint_after(std::time::Duration::from_secs(1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn graph_config(
        name: &str,
        component: &str,
        publisher_exchange: Option<&str>,
        subscription_exchange: Option<&str>,
        broker_id: Option<&str>,
        post_broker_id: Option<&str>,
        directory: Option<&str>,
        post_base_dir: Option<&str>,
    ) -> ConfigInfo {
        ConfigInfo {
            name: name.to_string(),
            component: component.to_string(),
            group_path: String::new(),
            publisher_links: publisher_exchange
                .map(|exchange| {
                    vec![ExchangeLink {
                        exchange: exchange.to_string(),
                        topic: "v03.post".to_string(),
                        broker_id: post_broker_id.map(str::to_string),
                    }]
                })
                .unwrap_or_default(),
            subscription_links: subscription_exchange
                .map(|exchange| {
                    vec![ExchangeLink {
                        exchange: exchange.to_string(),
                        topic: "v03.#".to_string(),
                        broker_id: broker_id.map(str::to_string),
                    }]
                })
                .unwrap_or_default(),
            file_path: format!("/tmp/{}.conf", name),
            broker_id: broker_id.map(str::to_string),
            post_broker_id: post_broker_id.map(str::to_string),
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: None,
            directory: directory.map(str::to_string),
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: post_base_dir.map(str::to_string),
            read_protocol: "file:".to_string(),
            write_protocol: "file:".to_string(),
            state: "stop".to_string(),
        }
    }

    struct DummyBackend;

    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    impl IoBackend for DummyBackend {
        async fn load_configs(&self) -> Vec<ConfigInfo> {
            vec![ConfigInfo {
                name: "test_node".to_string(),
                component: "subscribe".to_string(),
                group_path: String::new(),
                publisher_links: vec![ExchangeLink {
                    exchange: "ex_post".to_string(),
                    topic: "v03.post".to_string(),
                    broker_id: None,
                }],
                subscription_links: vec![ExchangeLink {
                    exchange: "ex_test".to_string(),
                    topic: "v03.#".to_string(),
                    broker_id: None,
                }],
                file_path: "/tmp/test.conf".to_string(),
                broker_id: None,
                post_broker_id: None,
                reference_broker_hosts: Vec::new(),
                broker_topic_prefix: String::new(),
                post_base_url: None,
                directory: Some("/tmp/data".to_string()),
                paths: Vec::new(),
                path_replacements: Vec::new(),
                post_base_dir: None,
                read_protocol: "file:".to_string(),
                write_protocol: "file:".to_string(),
                state: "run".to_string(),
            }]
        }
        async fn read_file(&self, _path: &str) -> Result<String, String> {
            Ok("test content".to_string())
        }
        async fn write_file(&self, _path: &str, _content: &str) -> Result<(), String> {
            Ok(())
        }
        async fn load_positions(&self) -> HashMap<String, (f32, f32)> {
            HashMap::new()
        }
        async fn save_positions(&self, _positions: HashMap<String, (f32, f32)>) -> Result<(), String> {
            Ok(())
        }
        async fn execute_action(&self, _action: &str, _target: &str) -> Result<String, String> {
            Ok("ok".to_string())
        }
    }

    #[test]
    fn test_myapp_initialization_and_build_graph() {
        let backend = Arc::new(DummyBackend);
        let mut app = MyApp::new(backend.clone());
        assert_eq!(app.zoom, 1.0);
        assert!(app.show_storage);
        assert!(app.open_editors.is_empty());

        let configs = vec![ConfigInfo {
            name: "n1".to_string(),
            component: "subscribe".to_string(),
            group_path: String::new(),
            publisher_links: vec![ExchangeLink {
                exchange: "ex2".to_string(),
                topic: "v03.post".to_string(),
                broker_id: None,
            }],
            subscription_links: vec![ExchangeLink {
                exchange: "ex1".to_string(),
                topic: "#".to_string(),
                broker_id: None,
            }],
            file_path: "/tmp/n1.conf".to_string(),
            broker_id: None,
            post_broker_id: None,
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: None,
            directory: Some("/tmp/data".to_string()),
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: None,
            read_protocol: "file:".to_string(),
            write_protocol: "file:".to_string(),
            state: "run".to_string(),
        }];
        let mut positions = HashMap::new();
        positions.insert("n1".to_string(), (50.0, 50.0));
        positions.insert(
            HIERARCHICAL_LAYOUT_VERSION_KEY.to_string(),
            (HIERARCHICAL_LAYOUT_VERSION, 0.0),
        );

        app.build_graph(configs, positions);
        assert_eq!(app.nodes.len(), 1);
        assert_eq!(app.nodes[0].pos, egui::pos2(50.0, 50.0));
    }

    #[test]
    fn message_flow_edges_are_mediated_by_exchange_nodes() {
        let config = |name: &str, component: &str, publisher_links: Vec<(&str, &str)>, subscription_links: Vec<(&str, &str)>| {
            ConfigInfo {
                name: name.to_string(),
                component: component.to_string(),
                group_path: String::new(),
                publisher_links: publisher_links
                    .into_iter()
                    .map(|(exchange, topic)| ExchangeLink {
                        exchange: exchange.to_string(),
                        topic: topic.to_string(),
                        broker_id: None,
                    })
                    .collect(),
                subscription_links: subscription_links
                    .into_iter()
                    .map(|(exchange, topic)| ExchangeLink {
                        exchange: exchange.to_string(),
                        topic: topic.to_string(),
                        broker_id: None,
                    })
                    .collect(),
                file_path: format!("/tmp/{}.conf", name),
                broker_id: None,
                post_broker_id: None,
                reference_broker_hosts: Vec::new(),
                broker_topic_prefix: String::new(),
                post_base_url: None,
                directory: None,
                paths: Vec::new(),
                path_replacements: Vec::new(),
                post_base_dir: None,
                read_protocol: "file:".to_string(),
                write_protocol: "file:".to_string(),
                state: "stop".to_string(),
            }
        };
        let mut app = MyApp::new(Arc::new(DummyBackend));
        app.build_graph(
            vec![
                config("publisher", "post", vec![("shared", "v03.post")], Vec::new()),
                config(
                    "subscriber",
                    "subscribe",
                    Vec::new(),
                    vec![("shared", "v03.post.#"), ("other", "v03.alert.#")],
                ),
                config("sender", "sender", Vec::new(), vec![("other", "v03.alert.#")]),
            ],
            HashMap::new(),
        );

        assert_eq!(
            app.exchange_nodes
                .iter()
                .map(|exchange| exchange.name.as_str())
                .collect::<HashSet<_>>(),
            HashSet::from(["shared", "other"])
        );
        assert_eq!(app.edges.len(), 4);
        assert!(app.edges.iter().any(|edge| {
            edge.start == GraphEndpoint::Config(0) && edge.end == GraphEndpoint::Exchange(0) && edge.label == "v03.post"
        }));
        assert!(app.edges.iter().any(|edge| {
            edge.start == GraphEndpoint::Exchange(0) && edge.end == GraphEndpoint::Config(1) && edge.label == "v03.post.#"
        }));
        assert!(app.edges.iter().any(|edge| {
            edge.start == GraphEndpoint::Exchange(1) && edge.end == GraphEndpoint::Config(1) && edge.label == "v03.alert.#"
        }));
        assert!(app
            .edges
            .iter()
            .any(|edge| { edge.start == GraphEndpoint::Exchange(1) && edge.end == GraphEndpoint::Config(2) }));
        assert!(app.edges.iter().all(|edge| {
            matches!(
                (edge.start, edge.end),
                (GraphEndpoint::Config(_), GraphEndpoint::Exchange(_)) | (GraphEndpoint::Exchange(_), GraphEndpoint::Config(_))
            )
        }));
    }

    #[test]
    fn foreign_broker_hosts_get_shared_circular_nodes_with_directed_edges() {
        let mut regular_broker = graph_config("regular", "subscribe", None, Some("input"), None, None, None, None);
        regular_broker.broker_id = Some("amqp://outside-broker:5672/vhost".to_string());
        regular_broker.reference_broker_hosts = vec!["localhost".to_string()];
        regular_broker.broker_topic_prefix = "v03.incoming".to_string();

        let mut duplicate_regular_link =
            graph_config("regular_duplicate", "subscribe", None, Some("input"), None, None, None, None);
        duplicate_regular_link.broker_id = Some("amqps://outside-broker:5671/vhost".to_string());
        duplicate_regular_link.reference_broker_hosts = vec!["localhost".to_string()];
        duplicate_regular_link.broker_topic_prefix = "v03.incoming".to_string();

        let mut post_broker = graph_config("post", "post", Some("output"), None, None, None, None, None);
        post_broker.post_broker_id = Some("amqps://outside-broker:5671/vhost".to_string());
        post_broker.reference_broker_hosts = vec!["LOCALHOST".to_string()];

        let mut local_broker = graph_config("local", "subscribe", None, Some("local"), None, None, None, None);
        local_broker.broker_id = Some("amqps://localhost:5671/vhost".to_string());
        local_broker.reference_broker_hosts = vec!["localhost".to_string()];

        let mut app = MyApp::new(Arc::new(DummyBackend));
        app.build_graph(
            vec![regular_broker, duplicate_regular_link, post_broker, local_broker],
            HashMap::new(),
        );

        assert_eq!(app.broker_nodes.len(), 1);
        assert_eq!(app.broker_nodes[0].host, "outside-broker");
        assert_eq!(
            app.edges
                .iter()
                .filter(|edge| {
                    edge.start == GraphEndpoint::Broker(0)
                        && edge.end == GraphEndpoint::Exchange(0)
                        && edge.label == "v03.incoming"
                })
                .count(),
            1
        );
        assert!(app.edges.iter().any(|edge| {
            edge.start == GraphEndpoint::Exchange(1) && edge.end == GraphEndpoint::Broker(0) && edge.label == "v03.post"
        }));
        assert!(app
            .edges
            .iter()
            .any(|edge| { edge.start == GraphEndpoint::Exchange(0) && edge.end == GraphEndpoint::Config(0) }));
        assert!(app
            .edges
            .iter()
            .any(|edge| { edge.start == GraphEndpoint::Config(2) && edge.end == GraphEndpoint::Exchange(1) }));
        assert!(app.exchange_nodes[0].external_broker);
        assert!(app.exchange_nodes[1].external_broker);
        assert!(!app.exchange_nodes[2].external_broker);
        assert!(app.edges.iter().all(|edge| {
            !matches!(
                (edge.start, edge.end),
                (GraphEndpoint::Broker(_), GraphEndpoint::Config(_)) | (GraphEndpoint::Config(_), GraphEndpoint::Broker(_))
            )
        }));
    }

    #[test]
    fn config_graph_links_come_from_resolved_publishers_and_bindings() {
        let mut config = crate::Config::new();
        config.apply_component_defaults("subscribe");
        config.parse_string("topicPrefix v03", "resolved.conf").unwrap();
        config
            .parse_string("broker amqp://reader@localhost/", "resolved.conf")
            .unwrap();
        config.parse_string("exchange input_one", "resolved.conf").unwrap();
        config.parse_string("subtopic one.#", "resolved.conf").unwrap();
        config.parse_string("exchange input_two", "resolved.conf").unwrap();
        config.parse_string("subtopic two.#", "resolved.conf").unwrap();
        config
            .parse_string("post_broker amqp://writer@localhost/", "resolved.conf")
            .unwrap();
        config.parse_string("post_exchange output_resolved", "resolved.conf").unwrap();
        config.parse_string("post_topicPrefix v03.alert", "resolved.conf").unwrap();
        config.finalize().unwrap();
        config.admin = Some(crate::broker::Broker::parse("amqp://admin@admin.example/").unwrap());
        config.feeder = Some(crate::broker::Broker::parse("amqp://feeder@feeder.example/").unwrap());

        let info = config_info_from_config(&config, "/tmp/resolved.conf", "subscribe", "stop".to_string(), None);
        let expected_broker_id = config.broker.as_ref().map(broker_identity);
        assert_eq!(
            info.subscription_links,
            vec![
                ExchangeLink {
                    exchange: "input_one".to_string(),
                    topic: "v03.one.#".to_string(),
                    broker_id: expected_broker_id.clone(),
                },
                ExchangeLink {
                    exchange: "input_two".to_string(),
                    topic: "v03.two.#".to_string(),
                    broker_id: expected_broker_id.clone(),
                },
            ]
        );
        assert_eq!(
            info.publisher_links,
            vec![ExchangeLink {
                exchange: "output_resolved".to_string(),
                topic: "v03.alert".to_string(),
                broker_id: expected_broker_id,
            }]
        );
        assert_eq!(info.broker_topic_prefix, "v03");
        assert_eq!(
            info.reference_broker_hosts,
            vec!["admin.example".to_string(), "feeder.example".to_string()]
        );
    }

    #[test]
    fn initial_auto_layout_keeps_configs_and_storage_from_overlapping() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let configs = (0..12)
            .map(|index| ConfigInfo {
                name: format!("long_configuration_name_{}", index),
                component: "subscribe".to_string(),
                group_path: String::new(),
                publisher_links: Vec::new(),
                subscription_links: Vec::new(),
                file_path: format!("/tmp/config_{}.conf", index),
                broker_id: None,
                post_broker_id: None,
                reference_broker_hosts: Vec::new(),
                broker_topic_prefix: String::new(),
                post_base_url: None,
                directory: Some(format!("/tmp/data/{}", index)),
                paths: Vec::new(),
                path_replacements: Vec::new(),
                post_base_dir: None,
                read_protocol: "file:".to_string(),
                write_protocol: "file:".to_string(),
                state: "stop".to_string(),
            })
            .collect();

        app.build_graph(configs, HashMap::new());

        let node_rects: Vec<_> = app
            .nodes
            .iter()
            .map(|node| egui::Rect::from_center_size(node.pos, estimated_config_node_size(&node.info)))
            .collect();
        for i in 0..node_rects.len() {
            for j in i + 1..node_rects.len() {
                assert!(
                    !node_rects[i].intersects(node_rects[j]),
                    "config nodes {} and {} overlap at {:?} and {:?}",
                    i,
                    j,
                    node_rects[i],
                    node_rects[j]
                );
            }
        }

        let storage_rects: Vec<_> = app
            .storage_nodes
            .iter()
            .map(|storage| egui::Rect::from_center_size(storage.pos, egui::vec2(140.0, 64.0)))
            .collect();
        for node_rect in &node_rects {
            assert!(storage_rects.iter().all(|rect| !rect.intersects(*node_rect)));
        }
        for i in 0..storage_rects.len() {
            for j in i + 1..storage_rects.len() {
                assert!(!storage_rects[i].intersects(storage_rects[j]));
            }
        }
    }

    #[test]
    fn hierarchical_layout_places_downstream_components_below_sources() {
        assert_eq!(hierarchical_ranks(4, &[(0, 1), (1, 2), (2, 0), (2, 3)]), vec![0, 0, 0, 1]);
        assert_eq!(hierarchical_ranks(3, &[(0, 1), (1, 2)]), vec![0, 1, 2]);
    }

    #[test]
    fn barycenter_ordering_reduces_crossings_between_layers() {
        let ranks = vec![0, 0, 1, 1];
        let edges = vec![(0, 3), (1, 2)];
        let layers = hierarchical_layer_order(4, &ranks, &edges);

        assert_eq!(layers, vec![vec![0, 1], vec![3, 2]]);
    }

    #[test]
    fn configs_with_equivalent_directories_share_storage() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let config = |name: &str, directory: Option<&str>, paths: Vec<&str>| ConfigInfo {
            name: name.to_string(),
            component: "subscribe".to_string(),
            group_path: String::new(),
            publisher_links: Vec::new(),
            subscription_links: Vec::new(),
            file_path: format!("/tmp/{}.conf", name),
            broker_id: None,
            post_broker_id: None,
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: None,
            directory: directory.map(str::to_string),
            paths: paths.into_iter().map(str::to_string).collect(),
            path_replacements: Vec::new(),
            post_base_dir: None,
            read_protocol: "pollUrl sftp://localhost".to_string(),
            write_protocol: "sendTo sftp://localhost".to_string(),
            state: "stop".to_string(),
        };

        app.build_graph(
            vec![
                config("first", Some("/tmp/storage/../data"), Vec::new()),
                config("second", Some("/tmp/other"), vec!["/tmp/data"]),
            ],
            HashMap::new(),
        );

        let shared = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/data"))
            .unwrap();
        assert_eq!(shared.writers.len(), 1);
        assert_eq!(shared.writers[0].config_idx, 0);
        assert_eq!(shared.readers.len(), 1);
        assert_eq!(shared.readers[0].config_idx, 1);
    }

    #[test]
    fn matching_broker_flow_infers_dotted_storage_read_vector() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let source = ConfigInfo {
            name: "writer".to_string(),
            component: "post".to_string(),
            group_path: String::new(),
            publisher_links: vec![ExchangeLink {
                exchange: "shared_exchange".to_string(),
                topic: "v03.post".to_string(),
                broker_id: None,
            }],
            subscription_links: Vec::new(),
            file_path: "/tmp/writer.conf".to_string(),
            broker_id: None,
            post_broker_id: Some("amqp://broker:5672/vhost".to_string()),
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: Some("https://cdn.example/data/".to_string()),
            directory: Some("/tmp/shared-data".to_string()),
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: None,
            read_protocol: "file:".to_string(),
            write_protocol: "file:".to_string(),
            state: "stop".to_string(),
        };
        let reader = ConfigInfo {
            name: "reader".to_string(),
            component: "subscribe".to_string(),
            group_path: String::new(),
            publisher_links: Vec::new(),
            subscription_links: vec![ExchangeLink {
                exchange: "shared_exchange".to_string(),
                topic: "v03.#".to_string(),
                broker_id: None,
            }],
            file_path: "/tmp/reader.conf".to_string(),
            broker_id: Some("amqp://broker:5672/vhost".to_string()),
            post_broker_id: None,
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: None,
            directory: None,
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: None,
            read_protocol: "file:".to_string(),
            write_protocol: "file:".to_string(),
            state: "stop".to_string(),
        };

        app.build_graph(vec![source, reader], HashMap::new());

        let storage = &app.storage_nodes[0];
        assert_eq!(storage.writers.len(), 1);
        assert_eq!(storage.readers.len(), 1);
        assert_eq!(storage.readers[0].config_idx, 1);
        assert_eq!(storage.readers[0].protocol, "https://cdn.example ...");
        assert!(storage.readers[0].inferred);
    }

    #[test]
    fn cpost_read_storage_is_inferred_for_matching_broker_consumer() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let source = ConfigInfo {
            name: "cpost_writer".to_string(),
            component: "cpost".to_string(),
            group_path: String::new(),
            publisher_links: vec![ExchangeLink {
                exchange: "cpost_exchange".to_string(),
                topic: "v03.post".to_string(),
                broker_id: None,
            }],
            subscription_links: Vec::new(),
            file_path: "/tmp/cpost_writer.conf".to_string(),
            broker_id: None,
            post_broker_id: Some("amqp://broker:5672/vhost".to_string()),
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: Some("http://localhost:8090/published/".to_string()),
            directory: None,
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: Some("/tmp/cpost-input".to_string()),
            read_protocol: "file:".to_string(),
            write_protocol: "file:".to_string(),
            state: "stop".to_string(),
        };
        let consumer = ConfigInfo {
            name: "consumer".to_string(),
            component: "subscribe".to_string(),
            group_path: String::new(),
            publisher_links: Vec::new(),
            subscription_links: vec![ExchangeLink {
                exchange: "cpost_exchange".to_string(),
                topic: "v03.#".to_string(),
                broker_id: None,
            }],
            file_path: "/tmp/consumer.conf".to_string(),
            broker_id: Some("amqp://broker:5672/vhost".to_string()),
            post_broker_id: None,
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: None,
            directory: None,
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: None,
            read_protocol: "file:".to_string(),
            write_protocol: "file:".to_string(),
            state: "stop".to_string(),
        };

        app.build_graph(vec![source, consumer], HashMap::new());

        let storage = &app.storage_nodes[0];
        assert_eq!(storage.readers.len(), 2);
        assert_eq!(storage.readers[0].config_idx, 0);
        assert!(!storage.readers[0].inferred);
        assert_eq!(storage.readers[1].config_idx, 1);
        assert!(storage.readers[1].inferred);
        assert_eq!(storage.readers[1].protocol, "http://localhost:8090 ...");
    }

    #[test]
    fn downstream_inference_uses_output_storage_instead_of_upstream_inputs() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let broker = "amqp://broker:5672/vhost";

        app.build_graph(
            vec![
                graph_config(
                    "upstream_post",
                    "post",
                    Some("upstream"),
                    None,
                    None,
                    Some(broker),
                    None,
                    Some("/tmp/upstream-input"),
                ),
                graph_config(
                    "downloading_subscriber",
                    "subscribe",
                    Some("downstream"),
                    Some("upstream"),
                    Some(broker),
                    Some(broker),
                    Some("/tmp/download-output"),
                    None,
                ),
                graph_config(
                    "downstream_subscriber",
                    "subscribe",
                    None,
                    Some("downstream"),
                    Some(broker),
                    None,
                    None,
                    None,
                ),
            ],
            HashMap::new(),
        );

        let upstream_input = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/upstream-input"))
            .unwrap();
        assert!(upstream_input
            .readers
            .iter()
            .any(|link| link.config_idx == 1 && link.inferred));
        assert!(!upstream_input.readers.iter().any(|link| link.config_idx == 2));

        let download_output = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/download-output"))
            .unwrap();
        assert!(download_output
            .readers
            .iter()
            .any(|link| link.config_idx == 2 && link.inferred));
    }

    #[test]
    fn downstream_inference_passes_through_inputs_when_no_output_storage_exists() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let broker = "amqp://broker:5672/vhost";

        app.build_graph(
            vec![
                graph_config(
                    "upstream_post",
                    "post",
                    Some("upstream"),
                    None,
                    None,
                    Some(broker),
                    None,
                    Some("/tmp/upstream-input"),
                ),
                graph_config(
                    "storage_less_relay",
                    "winnow",
                    Some("downstream"),
                    Some("upstream"),
                    Some(broker),
                    Some(broker),
                    None,
                    None,
                ),
                graph_config(
                    "downstream_subscriber",
                    "subscribe",
                    None,
                    Some("downstream"),
                    Some(broker),
                    None,
                    None,
                    None,
                ),
            ],
            HashMap::new(),
        );

        let upstream_input = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/upstream-input"))
            .unwrap();
        assert!(upstream_input
            .readers
            .iter()
            .any(|link| link.config_idx == 1 && link.inferred));
        assert!(upstream_input
            .readers
            .iter()
            .any(|link| link.config_idx == 2 && link.inferred));
    }

    #[test]
    fn path_replace_creates_an_inferred_outbound_storage_edge() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        app.build_graph(
            vec![ConfigInfo {
                name: "transformer".to_string(),
                component: "subscribe".to_string(),
                group_path: String::new(),
                publisher_links: Vec::new(),
                subscription_links: vec![ExchangeLink {
                    exchange: "input".to_string(),
                    topic: "v03.#".to_string(),
                    broker_id: None,
                }],
                file_path: "/tmp/transformer.conf".to_string(),
                broker_id: None,
                post_broker_id: None,
                reference_broker_hosts: Vec::new(),
                broker_topic_prefix: String::new(),
                post_base_url: None,
                directory: None,
                paths: vec!["/tmp/input/before".to_string()],
                path_replacements: vec!["before,after".to_string()],
                post_base_dir: None,
                read_protocol: "file:".to_string(),
                write_protocol: "file:".to_string(),
                state: "stop".to_string(),
            }],
            HashMap::new(),
        );

        assert_eq!(app.storage_nodes.len(), 2);
        let output = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/input/after"))
            .unwrap();
        assert_eq!(output.writers.len(), 1);
        assert_eq!(output.writers[0].config_idx, 0);
        assert!(output.writers[0].inferred);
    }

    #[test]
    fn path_replace_uses_matching_publisher_broker_when_config_has_multiple_publishers() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let amqp_broker = "amqp://localhost:5672/";
        let mqtt_broker = "mqtt://localhost:1883/";
        app.build_graph(
            vec![
                ConfigInfo {
                    name: "f40".to_string(),
                    component: "watch".to_string(),
                    group_path: String::new(),
                    publisher_links: vec![
                        ExchangeLink {
                            exchange: "xs_tsource".to_string(),
                            topic: "v03.post".to_string(),
                            broker_id: Some(amqp_broker.to_string()),
                        },
                        ExchangeLink {
                            exchange: "xs_tsource".to_string(),
                            topic: "v03.post".to_string(),
                            broker_id: Some(mqtt_broker.to_string()),
                        },
                    ],
                    subscription_links: Vec::new(),
                    file_path: "/tmp/watch/f40.conf".to_string(),
                    broker_id: None,
                    // This is the last post_broker in the config. The earlier
                    // AMQP publisher still has its own broker identity above.
                    post_broker_id: Some(mqtt_broker.to_string()),
                    reference_broker_hosts: vec!["localhost".to_string()],
                    broker_topic_prefix: String::new(),
                    post_base_url: Some("file:/".to_string()),
                    directory: None,
                    paths: vec!["/tmp/downloaded_by_sub_amqp".to_string()],
                    path_replacements: Vec::new(),
                    post_base_dir: None,
                    read_protocol: "file:".to_string(),
                    write_protocol: "file:".to_string(),
                    state: "stop".to_string(),
                },
                ConfigInfo {
                    name: "tsource2send_f50".to_string(),
                    component: "sender".to_string(),
                    group_path: String::new(),
                    publisher_links: Vec::new(),
                    subscription_links: vec![ExchangeLink {
                        exchange: "xs_tsource".to_string(),
                        topic: "v03.post.#".to_string(),
                        broker_id: Some(amqp_broker.to_string()),
                    }],
                    file_path: "/tmp/sender/tsource2send_f50.conf".to_string(),
                    broker_id: Some(amqp_broker.to_string()),
                    post_broker_id: None,
                    reference_broker_hosts: vec!["localhost".to_string()],
                    broker_topic_prefix: String::new(),
                    post_base_url: None,
                    directory: None,
                    paths: Vec::new(),
                    path_replacements: vec!["downloaded_by_sub_amqp,sent_by_tsource2send".to_string()],
                    post_base_dir: None,
                    read_protocol: "file:".to_string(),
                    write_protocol: "file:".to_string(),
                    state: "stop".to_string(),
                },
            ],
            HashMap::new(),
        );

        let input = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/downloaded_by_sub_amqp"))
            .unwrap();
        assert!(input.readers.iter().any(|link| link.config_idx == 1 && link.inferred));

        let output = app
            .storage_nodes
            .iter()
            .find(|storage| storage.path == normalize_storage_path("/tmp/sent_by_tsource2send"))
            .unwrap();
        assert!(output.writers.iter().any(|link| link.config_idx == 1 && link.inferred));
    }

    #[test]
    fn status_snapshot_updates_node_color_without_rebuilding_graph() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let initial = graph_config("sender", "sender", None, None, None, None, None, None);
        app.build_graph(vec![initial.clone()], HashMap::new());
        assert_eq!(app.nodes[0].color, config_state_color("stop"));

        let mut running = initial.clone();
        running.state = "run".to_string();
        app.update_node_states(vec![running.clone()]);
        assert_eq!(app.nodes[0].info.state, "run");
        assert_eq!(app.nodes[0].color, config_state_color("run"));

        running.state = "inte".to_string();
        app.update_node_states(vec![running]);
        assert_eq!(app.nodes[0].color, config_state_color("inte"));
    }

    #[test]
    fn config_group_frames_include_nested_group_configs() {
        let make_node = |name: &str, group_path: &str, pos: egui::Pos2| {
            let mut info = graph_config(name, "shovel", None, None, None, None, None, None);
            info.group_path = group_path.to_string();
            Node {
                info,
                pos,
                color: egui::Color32::LIGHT_GRAY,
            }
        };
        let nodes = vec![
            make_node("small_a", "hpc_mirroring/small", egui::pos2(100.0, 100.0)),
            make_node("small_b", "hpc_mirroring/small", egui::pos2(300.0, 100.0)),
            make_node("large_a", "hpc_mirroring/large", egui::pos2(500.0, 250.0)),
            make_node("default_a", "", egui::pos2(700.0, 400.0)),
            make_node("default_b", "", egui::pos2(900.0, 400.0)),
        ];

        let frames = config_group_frames(&nodes, 1.0, egui::Vec2::ZERO);
        let default = frames.iter().find(|(path, _)| path.is_empty()).unwrap().1;
        assert!(default.contains(egui::pos2(700.0, 400.0)));
        assert!(default.contains(egui::pos2(900.0, 400.0)));
        let root = frames.iter().find(|(path, _)| path == "hpc_mirroring").unwrap().1;
        let small = frames.iter().find(|(path, _)| path == "hpc_mirroring/small").unwrap().1;
        let large = frames.iter().find(|(path, _)| path == "hpc_mirroring/large").unwrap().1;

        assert!(root.contains(small.min) && root.contains(small.max));
        assert!(root.contains(large.min) && root.contains(large.max));
    }

    #[test]
    fn status_refresh_interval_restores_from_saved_view_settings() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let mut positions = HashMap::new();
        positions.insert(STATUS_REFRESH_INTERVAL_KEY.to_string(), (15.0, 0.0));

        app.build_graph(Vec::new(), positions);

        assert_eq!(app.status_refresh_interval_secs, 15);
        assert!(is_local_view_state_key(STATUS_REFRESH_INTERVAL_KEY));
    }

    #[test]
    fn explicit_post_base_dir_is_a_read_only_storage_for_post_family() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let config = |name: &str, component: &str| ConfigInfo {
            name: name.to_string(),
            component: component.to_string(),
            group_path: String::new(),
            publisher_links: Vec::new(),
            subscription_links: Vec::new(),
            file_path: format!("/tmp/{}.conf", name),
            broker_id: None,
            post_broker_id: None,
            reference_broker_hosts: Vec::new(),
            broker_topic_prefix: String::new(),
            post_base_url: None,
            directory: None,
            paths: Vec::new(),
            path_replacements: Vec::new(),
            post_base_dir: Some("/tmp/shared-input".to_string()),
            read_protocol: "pollUrl sftp://localhost".to_string(),
            write_protocol: "file:".to_string(),
            state: "stop".to_string(),
        };

        app.build_graph(
            vec![config("cpost_reader", "cpost"), config("sarra_ignored", "sarra")],
            HashMap::new(),
        );

        assert_eq!(app.storage_nodes.len(), 1);
        assert_eq!(app.storage_nodes[0].readers.len(), 1);
        assert_eq!(app.storage_nodes[0].readers[0].config_idx, 0);
        assert_eq!(app.storage_nodes[0].readers[0].protocol, "file:");
        assert!(app.storage_nodes[0].writers.is_empty());
    }

    #[test]
    fn implicit_default_directory_is_not_shown_as_storage() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        app.build_graph(
            vec![ConfigInfo {
                name: "default_dir".to_string(),
                component: "subscribe".to_string(),
                group_path: String::new(),
                publisher_links: Vec::new(),
                subscription_links: Vec::new(),
                file_path: "/tmp/default_dir.conf".to_string(),
                broker_id: None,
                post_broker_id: None,
                reference_broker_hosts: Vec::new(),
                broker_topic_prefix: String::new(),
                post_base_url: None,
                directory: None,
                paths: Vec::new(),
                path_replacements: Vec::new(),
                post_base_dir: None,
                read_protocol: "file:".to_string(),
                write_protocol: "file:".to_string(),
                state: "stop".to_string(),
            }],
            HashMap::new(),
        );

        assert!(app.storage_nodes.is_empty());
    }

    #[test]
    fn show_storage_setting_restores_from_saved_positions() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let mut positions = HashMap::new();
        positions.insert(SHOW_STORAGE_POSITION_KEY.to_string(), (0.0, 0.0));

        app.build_graph(Vec::new(), positions);

        assert!(!app.show_storage);
    }

    #[test]
    fn graph_view_restores_saved_pan_and_zoom() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        let mut positions = HashMap::new();
        positions.insert(GRAPH_VIEW_OFFSET_KEY.to_string(), (125.0, -40.0));
        positions.insert(GRAPH_VIEW_ZOOM_KEY.to_string(), (1.75, 0.0));

        app.build_graph(Vec::new(), positions);

        assert_eq!(app.offset, egui::vec2(125.0, -40.0));
        assert_eq!(app.zoom, 1.75);
    }

    #[test]
    fn unresolved_variable_paths_are_not_prefixed_with_working_directory() {
        assert_eq!(normalize_storage_path("${SAMPLEDATA}"), "${SAMPLEDATA}");
    }

    #[test]
    fn overlapping_edge_labels_are_moved_to_separate_lanes() {
        let first = egui::Rect::from_min_size(egui::pos2(10.0, 10.0), egui::vec2(80.0, 16.0));
        let overlapping = egui::Rect::from_min_size(egui::pos2(40.0, 12.0), egui::vec2(80.0, 16.0));
        let placed = find_non_overlapping_label_rect(overlapping, &[first], 20.0);

        assert!(!first.intersects(placed));
    }

    #[test]
    fn storage_protocol_labels_identify_local_and_sftp_access() {
        assert_eq!(storage_protocol_label(None), "file:");
        assert_eq!(storage_protocol_label(Some(("pollUrl", "file:///data/in"))), "file:");
        assert_eq!(
            storage_protocol_label(Some(("sendTo", "sftp://alice:secret@example.com/out"))),
            "sendTo sftp://alice@example.com/out"
        );
        assert_eq!(
            post_base_url_prefix_label("https://files.example:8443/data/"),
            "https://files.example:8443 ..."
        );
        assert_eq!(post_base_url_prefix_label("file:///data"), "file:");
        assert_eq!(
            post_base_url_prefix_label("sftp://peter:secret@localhost/data/"),
            "sftp://peter@localhost ..."
        );
        assert_eq!(
            storage_link_color(&StorageLink {
                config_idx: 0,
                protocol: "http://localhost ...".to_string(),
                inferred: true,
            }),
            egui::Color32::from_rgb(45, 115, 220)
        );
        assert_eq!(
            storage_link_color(&StorageLink {
                config_idx: 0,
                protocol: "sftp://localhost ...".to_string(),
                inferred: true,
            }),
            egui::Color32::BLACK
        );
    }

    #[test]
    fn remote_show_output_parses_multiple_resolved_configs() {
        let config = crate::Config::new();
        let json = serde_json::to_string_pretty(&config).unwrap();
        let output = format!(
            "--- Configuration: /remote/configs/subscribe/one.conf ---\n{}\n--- Configuration: /remote/configs/post/two.conf ---\n{}\n",
            json, json
        );

        let resolved = parse_show_output(&output).unwrap();

        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[0].0, "/remote/configs/subscribe/one.conf");
        assert_eq!(resolved[1].0, "/remote/configs/post/two.conf");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn python_dump_status_parser_reads_component_config_states() {
        let output = concat!(
            "startup note\n",
            "{\n",
            "\"Processes\": {},\n",
            "\"Configs\": {\n",
            "  \"subscribe\": {\n",
            "    \"active\": {\"status\": \"running\", \"instances\": 1},\n",
            "    \"disabled_flow\": {\"status\": \"disabled\", \"instances\": 0}\n",
            "  }\n",
            "},\n",
            "\"States\": {},\n",
            "\"Bindings\": {},\n",
            "\"broker summaries\": {},\n",
            "\"Missing instances\": []\n",
            "}\n"
        );

        let states = parse_python_dump_states(output).unwrap();

        assert_eq!(states.get("subscribe/active").map(String::as_str), Some("running"));
        assert_eq!(states.get("subscribe/disabled_flow").map(String::as_str), Some("disabled"));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn status_parser_uses_group_headings_as_identity_prefixes() {
        let output = concat!(
            "Component/Config                    State      Processes  Msg/s      Last HK\n",
            "----------------                    -----      ---------  -----      -------\n",
            "Grouping: hpc_mirroring/small\n",
            "------------------------------\n",
            "shovel/feed                         run        1/1        -          -\n",
            "Grouping: default\n",
            "------------------------------\n",
            "subscribe/amqp                      stop       0/1        -          -\n",
        );

        let states = parse_status_output(output);

        assert_eq!(states.get("hpc_mirroring/small/shovel/feed").map(String::as_str), Some("run"));
        assert_eq!(states.get("subscribe/amqp").map(String::as_str), Some("stop"));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn python_backend_log_path_uses_sr4p_cache_tree() {
        let backend = Sr3Backend::new(std::path::PathBuf::from("/home/test/.config/sr3"));
        let expected = backend.cache_dir().join("log").join("subscribe_rabbitmq_f31_01.log");

        assert_eq!(
            std::path::PathBuf::from(backend.log_file_path("", "subscribe", "rabbitmq_f31", 1)),
            expected
        );
    }

    #[test]
    fn ssh_config_dir_uses_agent_auth_and_remote_path() {
        let backend = SshBackend::from_config_dir("ssh://peter@example.test:2222/home/peter/.config/sr4p").unwrap();

        assert_eq!(backend.destination, "peter@example.test");
        assert_eq!(backend.port, Some(2222));
        assert_eq!(backend.remote_config_dir.as_deref(), Some("/home/peter/.config/sr4p"));
        assert_eq!(backend.storage_namespace, "ssh://example.test:2222");
        let command = backend.sr4p_command(&["show"]);
        assert!(command.contains("$HOME/.cargo/bin/sr4p"));
        assert!(command.contains("--configDir"));
        let default_backend = SshBackend::from_config_dir("ssh://example.test").unwrap();
        assert_eq!(default_backend.remote_config_dir, None);
        assert!(!default_backend.sr4p_command(&["status"]).contains("--configDir"));
        assert!(SshBackend::from_config_dir("ssh://peter:secret@example.test/home/peter/.config/sr4p").is_err());
    }

    #[test]
    fn remote_positions_split_shared_layout_from_local_view_state() {
        let mut positions = HashMap::new();
        positions.insert("config-name".to_string(), (10.0, 20.0));
        positions.insert("storage:/data".to_string(), (30.0, 40.0));
        positions.insert(SHOW_STORAGE_POSITION_KEY.to_string(), (0.0, 0.0));
        positions.insert(GRAPH_VIEW_OFFSET_KEY.to_string(), (100.0, -50.0));
        positions.insert(GRAPH_VIEW_ZOOM_KEY.to_string(), (1.5, 0.0));

        let (shared_layout, local_view) = split_remote_positions(positions);

        assert_eq!(shared_layout.len(), 2);
        assert!(shared_layout.contains_key("config-name"));
        assert!(shared_layout.contains_key("storage:/data"));
        assert_eq!(local_view.len(), 3);
        assert!(local_view.contains_key(SHOW_STORAGE_POSITION_KEY));
        assert!(local_view.contains_key(GRAPH_VIEW_OFFSET_KEY));
        assert!(local_view.contains_key(GRAPH_VIEW_ZOOM_KEY));
    }

    #[test]
    fn remote_view_changes_do_not_mark_shared_layout_as_changed() {
        let mut baseline = HashMap::new();
        baseline.insert("config-one".to_string(), (10.0, 20.0));
        baseline.insert("storage-one".to_string(), (30.0, 40.0));
        let mut current = baseline.clone();
        current.insert(SHOW_STORAGE_POSITION_KEY.to_string(), (0.0, 0.0));
        current.insert(GRAPH_VIEW_OFFSET_KEY.to_string(), (100.0, 50.0));
        current.insert(GRAPH_VIEW_ZOOM_KEY.to_string(), (1.5, 0.0));

        assert!(changed_layout_positions(&current, &baseline).is_empty());

        current.insert("config-one".to_string(), (11.0, 20.0));
        assert_eq!(
            changed_layout_positions(&current, &baseline),
            HashMap::from([("config-one".to_string(), (11.0, 20.0))])
        );
    }

    #[test]
    fn raw_remote_config_directives_recover_legacy_storage_fields() {
        let parsed = parse_raw_storage_directives(
            "/remote/cpost/example.conf:path ${SAMPLEDATA}\n/remote/cpost/example.conf:post_baseDir /shared/output\n/remote/cpost/example.conf:pathReplace /incoming/,/outgoing/\n/remote/post/writer.conf:directory /shared/output\n",
        );

        let cpost = parsed.get("/remote/cpost/example.conf").unwrap();
        assert_eq!(cpost.paths, vec!["${SAMPLEDATA}"]);
        assert_eq!(cpost.post_base_dir.as_deref(), Some("/shared/output"));
        assert_eq!(cpost.path_replacements, vec!["/incoming/,/outgoing/"]);
        assert_eq!(
            parsed.get("/remote/post/writer.conf").unwrap().directory.as_deref(),
            Some("/shared/output")
        );
    }

    #[test]
    fn test_multiple_open_editors() {
        let backend = Arc::new(DummyBackend);
        let mut app = MyApp::new(backend);

        let ed1 = OpenEditor {
            window_key: config_window_key("/tmp/n1.conf", ConfigWindowMode::Edit),
            file_path: "/tmp/n1.conf".to_string(),
            content: "key1 = val1".to_string(),
            node_name: "n1".to_string(),
            node_component: "subscribe".to_string(),
            mode: ConfigWindowMode::Edit,
            log_lines: Vec::new(),
            last_log_fetch_time: -100.0,
            save_status: None,
            is_open: true,
        };

        let ed2 = OpenEditor {
            window_key: config_window_key("/tmp/n2.conf", ConfigWindowMode::Edit),
            file_path: "/tmp/n2.conf".to_string(),
            content: "key2 = val2".to_string(),
            node_name: "n2".to_string(),
            node_component: "sender".to_string(),
            mode: ConfigWindowMode::Edit,
            log_lines: Vec::new(),
            last_log_fetch_time: -100.0,
            save_status: None,
            is_open: true,
        };

        app.open_editors.insert(ed1.window_key.clone(), ed1);
        app.open_editors.insert(ed2.window_key.clone(), ed2);

        assert_eq!(app.open_editors.len(), 2);
        assert!(
            app.open_editors
                .get(&config_window_key("/tmp/n1.conf", ConfigWindowMode::Edit))
                .unwrap()
                .is_open
        );
        assert!(
            app.open_editors
                .get(&config_window_key("/tmp/n2.conf", ConfigWindowMode::Edit))
                .unwrap()
                .is_open
        );
    }

    #[test]
    fn show_action_opens_a_read_only_resolved_config_window() {
        let mut app = MyApp::new(Arc::new(DummyBackend));
        app.open_config_window(
            "/tmp/show.conf".to_string(),
            "show_config".to_string(),
            "subscribe".to_string(),
            ConfigWindowMode::Show,
            &egui::Context::default(),
        );
        app.open_config_window(
            "/tmp/show.conf".to_string(),
            "show_config".to_string(),
            "subscribe".to_string(),
            ConfigWindowMode::Edit,
            &egui::Context::default(),
        );

        let show_key = config_window_key("/tmp/show.conf", ConfigWindowMode::Show);
        let edit_key = config_window_key("/tmp/show.conf", ConfigWindowMode::Edit);
        let show_window = app.open_editors.get(&show_key).unwrap();
        let edit_window = app.open_editors.get(&edit_key).unwrap();
        assert_eq!(show_window.mode, ConfigWindowMode::Show);
        assert_eq!(show_window.content, "ok");
        assert!(show_window.is_open);
        assert_eq!(edit_window.mode, ConfigWindowMode::Edit);
        assert_eq!(edit_window.content, "test content");
        assert_eq!(app.open_editors.len(), 2);
    }

    #[test]
    fn test_log_fetching_and_expiration() {
        struct LogBackend;
        #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
        #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
        impl IoBackend for LogBackend {
            async fn load_configs(&self) -> Vec<ConfigInfo> {
                vec![]
            }
            async fn read_file(&self, _path: &str) -> Result<String, String> {
                let mut lines = Vec::new();
                for i in 1..=300 {
                    lines.push(format!("log line {}", i));
                }
                Ok(lines.join("\n"))
            }
            async fn write_file(&self, _path: &str, _content: &str) -> Result<(), String> {
                Ok(())
            }
            async fn load_positions(&self) -> HashMap<String, (f32, f32)> {
                HashMap::new()
            }
            async fn save_positions(&self, _positions: HashMap<String, (f32, f32)>) -> Result<(), String> {
                Ok(())
            }
            async fn execute_action(&self, _action: &str, _target: &str) -> Result<String, String> {
                Ok("ok".to_string())
            }
        }

        let mut app = MyApp::new(Arc::new(LogBackend));
        let file_path = "/tmp/test.conf".to_string();
        let ed = OpenEditor {
            window_key: config_window_key(&file_path, ConfigWindowMode::Edit),
            file_path: file_path.clone(),
            content: "test".to_string(),
            node_name: "test_node".to_string(),
            node_component: "subscribe".to_string(),
            mode: ConfigWindowMode::Edit,
            log_lines: Vec::new(),
            last_log_fetch_time: -100.0,
            save_status: None,
            is_open: true,
        };
        let window_key = ed.window_key.clone();
        app.open_editors.insert(window_key.clone(), ed);

        let ctx = egui::Context::default();
        app.fetch_logs_for(&window_key, &ctx);

        let ed_updated = app.open_editors.get(&window_key).unwrap();
        // Max log lines is 200, so older lines 1..100 expired
        assert_eq!(ed_updated.log_lines.len(), 200);
        assert_eq!(ed_updated.log_lines.first().unwrap(), "log line 101");
        assert_eq!(ed_updated.log_lines.last().unwrap(), "log line 300");
    }
}
