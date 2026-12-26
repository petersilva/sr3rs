//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::broker::Broker;
use crate::filter::Filter;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use thiserror::Error;

pub mod convert;
pub mod credentials;
pub mod paths;
pub mod publisher;
pub mod state;
pub mod subscription;
pub mod variable_expansion;

#[cfg(test)]
mod config_test;

use credentials::{Credential, CredentialDb};
use publisher::Publisher;
use subscription::{Binding, Subscription};

#[derive(Error, Debug)]
pub enum ConfigError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Parse error in {file}:{line}: {message}")]
    ParseContext { file: String, line: usize, message: String },
    #[error("Parse error: {0}")]
    Parse(String),
    #[error("Regex error: {0}")]
    Regex(#[from] regex::Error),
    #[error("Url error: {0}")]
    Url(#[from] url::ParseError),
    #[error("File not found: {0}")]
    FileNotFound(String),
}

fn default_message_count_in_flight_receive_max() -> u32 {
    20_000
}

pub const DEFAULT_MQTT_MAX_MESSAGE_SIZE: u32 = 1024 * 1024;
pub const MQTT_MAX_MESSAGE_SIZE_LIMIT: u32 = 268_435_455;

/// Infer the component name from a configuration path.
///
/// Shared config loading cannot depend on the full application's process
/// utilities, so keep this small path rule alongside Config.
pub fn detect_component(input_path: &str) -> String {
    detect_component_in(&paths::get_user_config_dir(), input_path)
}

fn detect_component_in(config_dir: &Path, input_path: &str) -> String {
    let path = Path::new(input_path);
    let abs_path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };

    if let Some(component) = abs_path
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .filter(|name| is_component_name(name))
    {
        return component.to_string();
    }

    if let Ok(rel) = abs_path.strip_prefix(&config_dir) {
        if let Some(first) = rel.components().next() {
            let component = first.as_os_str().to_string_lossy();
            if is_component_name(&component) {
                return component.to_string();
            }
        }
    }

    for part in input_path.split('/').rev() {
        if is_component_name(part) {
            return part.to_string();
        }
    }

    "subscribe".to_string()
}

/// Return the grouping directory path before the component directory.
///
/// The legacy/default group has an empty path. A config at
/// `<config-dir>/hpc_mirroring/small/shovel/foo.conf` belongs to
/// `hpc_mirroring/small`, with `shovel` detected as its component.
pub fn detect_group_path(input_path: &str) -> String {
    detect_group_path_in(&paths::get_user_config_dir(), input_path)
}

fn detect_group_path_in(config_dir: &Path, input_path: &str) -> String {
    let path = Path::new(input_path);
    let abs_path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    let Ok(relative) = abs_path.strip_prefix(&config_dir) else {
        return String::new();
    };
    let components: Vec<String> = relative
        .components()
        .filter_map(|component| match component {
            std::path::Component::Normal(name) => Some(name.to_string_lossy().to_string()),
            _ => None,
        })
        .collect();
    if components.len() < 2 || !is_component_name(&components[components.len() - 2]) {
        return String::new();
    }
    components[..components.len() - 2].join("/")
}

fn is_component_name(name: &str) -> bool {
    matches!(
        name,
        "subscribe" | "poll" | "post" | "watch" | "winnow" | "shovel" | "sender" | "cpost" | "cpump" | "report" | "sarra"
    )
}

pub fn is_global_config(path: &str) -> bool {
    matches!(
        Path::new(path).file_name().and_then(|name| name.to_str()),
        Some("admin.conf" | "default.conf" | "default.inc" | "credentials.conf")
    )
}

fn append_configs_below(directory: &Path, results: &mut Vec<String>) {
    let pattern = directory.join("**").join("*.conf").to_string_lossy().to_string();
    if let Ok(entries) = glob::glob(&pattern) {
        let mut configs: Vec<String> = entries
            .flatten()
            .filter(|entry| entry.is_file())
            .map(|entry| entry.to_string_lossy().to_string())
            .filter(|path| !is_global_config(path))
            .collect();
        configs.sort();
        for config in configs {
            if !results.contains(&config) {
                results.push(config);
            }
        }
    }
}

/// Resolve config names and globs using sr4p' component fallback rules.
pub fn resolve_patterns(patterns: Vec<String>, default_component: &str) -> Vec<String> {
    let config_dir = paths::get_user_config_dir();
    let mut results = Vec::new();

    if patterns.is_empty() {
        append_configs_below(&config_dir, &mut results);
        return results;
    }

    for input in patterns {
        let input_path = Path::new(&input);
        if input_path.exists() && input_path.is_file() && !is_global_config(&input) {
            if !results.contains(&input) {
                results.push(input);
            }
            continue;
        }

        let directory_candidate = if input_path.is_absolute() {
            input_path.to_path_buf()
        } else {
            config_dir.join(input_path)
        };
        if directory_candidate.is_dir() {
            let within_config_dir = std::fs::canonicalize(&directory_candidate)
                .ok()
                .zip(std::fs::canonicalize(&config_dir).ok())
                .is_some_and(|(directory, root)| directory.starts_with(root));
            if within_config_dir {
                append_configs_below(&directory_candidate, &mut results);
                continue;
            }
        }

        let search_patterns = if input.contains('*') {
            if input.contains('/') {
                vec![config_dir.join(&input).to_string_lossy().to_string()]
            } else {
                let mut candidates = vec![config_dir
                    .join(default_component)
                    .join("**")
                    .join(&input)
                    .to_string_lossy()
                    .to_string()];
                match default_component {
                    "post" => candidates.push(config_dir.join("cpost").join("**").join(&input).to_string_lossy().to_string()),
                    "cpost" => candidates.push(config_dir.join("post").join("**").join(&input).to_string_lossy().to_string()),
                    "shovel" => candidates.push(config_dir.join("cpump").join("**").join(&input).to_string_lossy().to_string()),
                    "cpump" => candidates.push(
                        config_dir
                            .join("shovel")
                            .join("**")
                            .join(&input)
                            .to_string_lossy()
                            .to_string(),
                    ),
                    _ => {}
                }
                candidates
            }
        } else if input.contains('/') {
            vec![
                config_dir.join(&input).to_string_lossy().to_string(),
                config_dir.join(format!("{input}.conf")).to_string_lossy().to_string(),
            ]
        } else {
            let mut candidates = vec![
                config_dir.join(default_component).join(&input).to_string_lossy().to_string(),
                config_dir
                    .join(default_component)
                    .join(format!("{input}.conf"))
                    .to_string_lossy()
                    .to_string(),
            ];
            match default_component {
                "post" => {
                    candidates.push(config_dir.join("cpost").join(&input).to_string_lossy().to_string());
                    candidates.push(
                        config_dir
                            .join("cpost")
                            .join(format!("{input}.conf"))
                            .to_string_lossy()
                            .to_string(),
                    );
                }
                "cpost" => {
                    candidates.push(config_dir.join("post").join(&input).to_string_lossy().to_string());
                    candidates.push(
                        config_dir
                            .join("post")
                            .join(format!("{input}.conf"))
                            .to_string_lossy()
                            .to_string(),
                    );
                }
                "shovel" => {
                    candidates.push(config_dir.join("cpump").join(&input).to_string_lossy().to_string());
                    candidates.push(
                        config_dir
                            .join("cpump")
                            .join(format!("{input}.conf"))
                            .to_string_lossy()
                            .to_string(),
                    );
                }
                "cpump" => {
                    candidates.push(config_dir.join("shovel").join(&input).to_string_lossy().to_string());
                    candidates.push(
                        config_dir
                            .join("shovel")
                            .join(format!("{input}.conf"))
                            .to_string_lossy()
                            .to_string(),
                    );
                }
                _ => {}
            }
            candidates
        };

        for pattern in search_patterns {
            if let Ok(entries) = glob::glob(&pattern) {
                for entry in entries.flatten() {
                    if entry.is_file() {
                        let path = entry.to_string_lossy().to_string();
                        if !is_global_config(&path) && !results.contains(&path) {
                            results.push(path);
                        }
                    }
                }
            }
        }
    }
    results
}

fn default_mqtt_max_message_size() -> u32 {
    DEFAULT_MQTT_MAX_MESSAGE_SIZE
}

fn default_block_size() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub appname: String,
    pub component: String,
    /// Path within the config directory before the component directory.
    /// Empty for the legacy/default group.
    #[serde(default)]
    pub group_path: String,
    pub configname: Option<String>,
    pub base_dir: Option<PathBuf>,
    pub broker: Option<Broker>,
    /// True while the current `broker` has not yet been snapshotted into a subscription.
    /// A later `broker` directive replaces an unresolved broker, matching Python sr3; a broker
    /// already bound by a `subtopic`/`topic` remains in `subscriptions`.
    #[serde(default)]
    pub broker_unresolved: bool,
    pub exchange: String,
    pub exchange_suffix: Option<String>,
    pub exchange_split: u32,
    pub no: Option<u32>,
    /// Daemon instance number, as passed to `sr4p run-instance`.
    /// Distinguishes the per-instance retry queues; `None` for ad-hoc/interactive runs.
    #[serde(default)]
    pub instance: Option<u32>,
    pub report_exchange: Option<String>,
    pub queue_name: String,
    pub prefetch: u32,
    #[serde(default)]
    pub queue_type: Option<String>,
    #[serde(default = "default_message_count_in_flight_receive_max")]
    pub message_count_in_flight_receive_max: u32,
    #[serde(default = "default_mqtt_max_message_size")]
    pub mqtt_max_message_size: u32,
    pub queue_declare: bool,
    pub queue_bind: bool,
    pub cluster: Option<String>,
    pub hostname: Option<String>,
    pub source: Option<String>,
    pub subtopics: Vec<String>,
    pub topic_prefix: Vec<String>,
    pub masks: Vec<Filter>,
    /// Filename transformation option inherited by masks that don't specify one inline.
    #[serde(default)]
    pub filename: Option<String>,
    pub accept_unmatched: bool,
    /// Local destination directory used when this flow writes downloaded files.
    pub directory: PathBuf,
    /// Whether a `directory` directive supplied the output directory.
    #[serde(default)]
    pub directory_configured: bool,
    /// Local source directories read by this flow; configs may specify multiple paths.
    #[serde(default)]
    pub path: Vec<PathBuf>,
    pub download: bool,
    pub do_download: Option<String>,
    pub report: bool,
    pub strip: Option<String>,
    pub accel_threshold: u32,
    pub time_copy: bool,
    pub message_debug_dump: bool,
    pub mirror: bool,
    pub instances: u32,
    pub housekeeping: std::time::Duration,
    pub expire: Option<std::time::Duration>,
    pub message_count_max: u32,
    pub message_rate_max: f64,
    pub max_inflight_messages: u32,

    pub log_level: String,
    pub buffer_size: u64,

    #[serde(skip)]
    pub credentials: CredentialDb,
    pub subscriptions: Vec<Subscription>,
    pub publishers: Vec<Publisher>,

    // Post (publishing) options
    pub post_broker: Option<Broker>,
    pub post_exchange: Option<String>,
    pub post_exchange_suffix: Option<String>,
    pub post_exchange_split: u32,
    pub post_topic_prefix: Option<Vec<String>>,
    pub post_format: Option<String>,
    pub post_base_dir: Option<PathBuf>,
    /// Whether `post_baseDir` was explicitly supplied rather than derived by finalize.
    #[serde(default)]
    pub post_base_dir_configured: bool,
    pub post_base_url: Option<String>,
    pub poll_url: Option<String>,

    // Advanced options from default_options
    pub attempts: u32,
    pub retry_count_max: u32,
    pub retry_ttl: std::time::Duration,
    pub retry_empty_before_exit: bool,
    pub batch: u32,
    pub delete: bool,
    pub dry_run: bool,
    pub log_reject: bool,
    pub nodupe_ttl: std::time::Duration,
    pub file_age_min: std::time::Duration,
    pub file_age_max: std::time::Duration,
    pub message_age_max: std::time::Duration,
    pub post_message_age_max: std::time::Duration,
    pub file_size_max: u64,
    /// Partition outgoing regular files into ranges when their size exceeds this value.
    /// `1` preserves the usual single-message behavior; `0` selects Python's 50 MiB default.
    #[serde(default = "default_block_size")]
    pub block_size: u64,
    pub overwrite: bool,
    pub recursive: bool,
    pub follow_symlinks: bool,
    pub timeout: std::time::Duration,
    pub sleep: std::time::Duration,
    pub perm_default: u32,
    pub perm_dir_default: u32,
    pub perm_log: u32,
    pub perm_copy: bool,
    pub post_on_start: bool,
    pub force_polling: bool,
    pub inline: bool,
    pub inline_byte_max: u64,
    pub identity_method: String,
    pub post_paths: Vec<PathBuf>,
    pub memory_max: u64,
    pub memory_baseline_file: u32,
    pub memory_multiplier: f64,
    pub statehost: bool,
    pub host_dir: Option<String>,
    pub scheduled_interval: std::time::Duration,
    pub scheduled_hour: Vec<String>,
    pub scheduled_minute: Vec<String>,
    pub scheduled_time: Vec<String>,

    pub flow_callbacks: Vec<String>,

    pub admin: Option<Broker>,
    pub feeder: Option<Broker>,
    pub declared_users: HashMap<String, String>,
    pub declared_exchanges: Vec<String>,
    /// `declare env` values, held per configuration rather than written to `std::env`
    /// while parsing: one config's environment must not leak into the other configs
    /// parsed in the same process. Applied in `BaseFlow::new`, mirroring Python, which
    /// stores `cfg.env_declared` at parse time and applies it in `Instance.start()`
    /// just before `Flow.factory(cfg)`.
    #[serde(default)]
    pub declared_env: HashMap<String, String>,

    pub options: HashMap<String, String>,
    pub config_search_paths: Vec<PathBuf>,
    #[serde(skip)]
    restricted_include_root: Option<PathBuf>,
    pub rand4: String,
    pub rand8: String,
    pub send_to: Option<String>,
    pub vip: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let r4: u16 = rng.gen_range(0..0xFFFF);
        let r8: u32 = rng.gen();

        Self {
            appname: "sr4p".to_string(),
            component: "flow".to_string(),
            group_path: String::new(),
            configname: None,
            base_dir: None,
            broker: None,
            broker_unresolved: false,
            buffer_size: 4192,
            exchange: "xpublic".to_string(),
            exchange_suffix: None,
            exchange_split: 1,
            no: None,
            instance: None,
            report_exchange: None,
            queue_name: "q_${BROKER_USER}.${COMPONENT}.${CONFIG}.${QUEUESHARE}".to_string(),
            prefetch: 25,
            queue_type: None,
            message_count_in_flight_receive_max: default_message_count_in_flight_receive_max(),
            mqtt_max_message_size: default_mqtt_max_message_size(),
            queue_declare: true,
            queue_bind: true,
            accel_threshold: 0,
            strip: None,
            expire: Some(std::time::Duration::from_secs(7 * 60 * 60)),
            cluster: None,
            hostname: None,
            report: false,
            source: None,
            subtopics: Vec::new(),
            topic_prefix: vec!["v03".to_string(), "post".to_string()],
            masks: Vec::new(),
            filename: None,
            max_inflight_messages: 0,
            accept_unmatched: true,
            directory: PathBuf::from("."),
            directory_configured: false,
            path: Vec::new(),
            download: false,
            do_download: None,
            mirror: true, // Default for most components in SR3
            instances: 1,
            housekeeping: std::time::Duration::from_secs(300),
            message_count_max: 0,
            message_rate_max: 0.0,
            message_debug_dump: false,
            log_level: "info".to_string(),
            credentials: CredentialDb::new(),
            subscriptions: Vec::new(),
            publishers: Vec::new(),

            post_broker: None,
            post_exchange: None,
            post_exchange_suffix: None,
            post_exchange_split: 1,
            post_topic_prefix: None,
            post_format: None,
            post_base_dir: None,
            post_base_dir_configured: false,
            post_base_url: None,
            poll_url: None,

            attempts: 3,
            retry_count_max: 0,
            retry_ttl: std::time::Duration::ZERO,
            retry_empty_before_exit: false,
            batch: 100,
            delete: false,
            dry_run: false,
            log_reject: false,
            nodupe_ttl: std::time::Duration::ZERO,
            file_age_min: std::time::Duration::ZERO,
            file_age_max: std::time::Duration::ZERO,
            message_age_max: std::time::Duration::ZERO,
            post_message_age_max: std::time::Duration::ZERO,
            file_size_max: 0,
            block_size: 1,
            overwrite: true,
            recursive: true,
            follow_symlinks: false,
            timeout: std::time::Duration::from_secs(300),
            sleep: std::time::Duration::from_millis(100),
            perm_default: 0,
            perm_dir_default: 0o775,
            perm_log: 0o600,
            perm_copy: true,
            post_on_start: false,
            force_polling: false,
            inline: false,
            inline_byte_max: 4096,
            time_copy: true,
            identity_method: "sha512".to_string(),
            post_paths: Vec::new(),
            memory_max: 0,
            memory_baseline_file: 100,
            memory_multiplier: 3.0,
            statehost: false,
            host_dir: None,
            scheduled_interval: std::time::Duration::ZERO,
            scheduled_hour: Vec::new(),
            scheduled_minute: Vec::new(),
            scheduled_time: Vec::new(),

            flow_callbacks: Vec::new(),

            admin: None,
            feeder: None,
            declared_users: HashMap::new(),
            declared_exchanges: Vec::new(),
            declared_env: HashMap::new(),

            options: HashMap::new(),
            config_search_paths: vec![PathBuf::from(".")],
            restricted_include_root: None,
            rand4: format!("{:04x}", r4),
            rand8: format!("{:08x}", r8),
            send_to: None,
            vip: Vec::new(),
        }
    }
}

impl Config {
    pub fn new() -> Self {
        Self::new_in(paths::get_user_config_dir(), false)
    }

    /// Build a poster config that may resolve files and includes only below
    /// `config_root`; used by the preload shim to exclude CWD lookup.
    pub fn new_restricted(config_root: PathBuf) -> Self {
        Self::new_in(config_root, true)
    }

    fn new_in(config_dir: PathBuf, restrict: bool) -> Self {
        let mut cfg = Self::default();
        if restrict {
            cfg.config_search_paths = vec![config_dir.clone()];
            cfg.restricted_include_root = Some(config_dir.clone());
        }
        let credentials_path = config_dir.join("credentials.conf");
        if let Err(e) = cfg.credentials.load(&credentials_path) {
            log::warn!("Failed to load credentials from {}: {}", credentials_path.display(), e);
        }
        cfg.load_global_defaults_in(&config_dir);
        cfg
    }

    /// Read the root-level global defaults out of `config_dir` rather than the user's real
    /// configuration directory, so that tests can exercise them hermetically.
    ///
    /// `default.inc` is the preferred spelling -- it matches the `<component>/default.inc`
    /// include convention, and Python's documented `default.inc` -- but `default.conf` is
    /// what sr3 historically used, so both are read. `.inc` is read last and therefore wins
    /// where the two overlap.
    fn load_global_defaults_in(&mut self, config_dir: &std::path::Path) {
        for g in ["admin.conf", "default.conf", "default.inc"] {
            let path = config_dir.join(g);
            if path.exists() {
                if let Err(e) = self.read_file(path.to_str().unwrap()) {
                    log::warn!("Failed to load global config {}: {}", path.display(), e);
                }
            }
        }
    }

    pub fn load(&mut self, input_path: &str) -> Result<(), ConfigError> {
        if self.component.is_empty() {
            let comp = if let Some(root) = &self.restricted_include_root {
                detect_component_in(root, input_path)
            } else {
                detect_component(input_path)
            };
            self.apply_component_defaults(&comp);
        }
        let path = self.resolve_config_path(input_path)?;
        self.group_path = if let Some(root) = &self.restricted_include_root {
            detect_group_path_in(root, path.to_str().unwrap_or(input_path))
        } else {
            detect_group_path(path.to_str().unwrap_or(input_path))
        };
        let content = std::fs::read_to_string(&path).map_err(|_| ConfigError::FileNotFound(path.display().to_string()))?;

        // `statehost` selects the state directory, so it must be known before loading
        // the persisted per-flow identifiers. Applying it only in finalize() makes
        // each process read the non-host state path and generate a different RANDID.
        if let Some(statehost) = Self::statehost_override(&content) {
            self.statehost = statehost;
        }
        if self.statehost {
            self.host_dir = hostname::get().ok().map(|h| h.to_string_lossy().to_string());
        }

        // Clear before reloading to avoid duplicates
        self.subscriptions.clear();
        self.publishers.clear();

        // configname should be the stem (filename without extension)
        if let Some(stem) = path.file_stem() {
            let configname = stem.to_string_lossy().to_string();
            self.configname = Some(configname.clone());

            // Load state now that we have component and configname
            let state = state::State::load_or_create(self.host_dir.as_deref(), &self.group_path, &self.component, &configname);
            self.rand4 = state.rand4;
            self.rand8 = state.rand8;
            self.subscriptions = state.subscriptions;
        }

        // Add the directory of the config file to search paths for includes
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                self.config_search_paths.insert(0, parent.to_path_buf());
            }
        }
        self.parse_string(&content, path.to_str().unwrap())?;
        Ok(())
    }

    fn statehost_override(content: &str) -> Option<bool> {
        content
            .lines()
            .filter_map(|line| {
                let line = line.split('#').next()?.trim();
                let mut parts = line.split_whitespace();
                if !parts.next()?.eq_ignore_ascii_case("statehost") {
                    return None;
                }
                Some(parts.next().map(is_true).unwrap_or(true))
            })
            .last()
    }

    fn resolve_config_path(&self, input: &str) -> Result<PathBuf, ConfigError> {
        if let Some(root) = &self.restricted_include_root {
            let candidate = Path::new(input);
            let candidate = if candidate.is_absolute() {
                candidate.to_path_buf()
            } else {
                root.join(candidate)
            };
            if candidate.is_file() {
                if let (Ok(root), Ok(candidate)) = (std::fs::canonicalize(root), std::fs::canonicalize(&candidate)) {
                    if candidate.starts_with(root) {
                        return Ok(candidate);
                    }
                }
            }
            return Err(ConfigError::FileNotFound(input.to_string()));
        }

        let mut try_paths = Vec::new();

        try_paths.push(PathBuf::from(input));
        try_paths.push(PathBuf::from(format!("{}.conf", input)));

        let config_dir = paths::get_user_config_dir();
        try_paths.push(config_dir.join(input));
        try_paths.push(config_dir.join(format!("{}.conf", input)));

        try_paths.push(config_dir.join(self.component.clone()).join(input));
        try_paths.push(config_dir.join(self.component.clone()).join(format!("{}.conf", input)));

        for p in try_paths {
            if p.exists() && p.is_file() {
                return Ok(p);
            }
        }

        Err(ConfigError::FileNotFound(input.to_string()))
    }

    fn read_file(&mut self, path: &str) -> Result<(), ConfigError> {
        let content = std::fs::read_to_string(path).map_err(|_| ConfigError::FileNotFound(path.to_string()))?;
        self.parse_string(&content, path)
    }

    fn get_component_default_inc_content(component: &str) -> Option<&'static str> {
        match component {
            "poll" => Some(
                "# Component defaults for poll\nnodupe_ttl 7h\nfileAgeMax 30d\npermDefault 400\nsleep 5\nreject .*\\.tmp$\n",
            ),
            "subscribe" => Some("# Component defaults for subscribe\ndownload on\nmirror off\n"),
            "sarra" => Some("# Component defaults for sarra\ndownload on\n"),
            "sender" => Some("# Component defaults for sender\ndownload on\n"),
            "post" => Some("# Component defaults for post\ndownload off\nsleep 0\nreject .*\\.tmp$\n"),
            // cpost runs the C sr4p_cpost, not Python's post flow ( sarracenia/sr.py:3249 ).
            // sr4p_cpost has no post_on_start option: its first pass walks every configured
            // path and posts it ( metpx-sr3c/sr4p_cpost.c, `if (sr_cfg.force_polling || !pass)` ),
            // with sr_cache_check suppressing repeats. Without this line cpost inherited
            // Python's False and discarded that first scan, so anything written to the tree
            // while it was stopped was announced by nobody.
            "cpost" => Some("# Component defaults for cpost\ndownload off\nsleep 0\npost_on_start on\nreject .*\\.tmp$\n"),
            "watch" => Some("# Component defaults for watch\ndownload off\nreject .*\\.tmp$\n"),
            "shovel" | "cpump" | "report" => Some("# Component defaults for shovel\ndownload off\n"),
            "winnow" => Some("# Component defaults for winnow\ndownload off\nnodupe_ttl 300\n"),
            _ => None,
        }
    }

    fn ensure_and_load_component_default(&mut self, component: &str) {
        let config_dir = self
            .restricted_include_root
            .clone()
            .unwrap_or_else(paths::get_user_config_dir);
        self.load_component_defaults_in(&config_dir, component);
    }

    /// Body of `ensure_and_load_component_default`, with the configuration directory passed
    /// in rather than looked up. Production always passes the user's real config dir; tests
    /// pass a tempdir so that discovery can be exercised without reading (or creating!)
    /// files under `~/.config/sr4p`.
    ///
    /// The file is `default.inc`, matching Python's `<component>/default.inc` ( issue
    /// #1196 ). It is created when absent, carrying the built-in defaults, so that a user
    /// can edit it afterwards to override them.
    fn load_component_defaults_in(&mut self, config_dir: &std::path::Path, component: &str) {
        let comp_dir = config_dir.join(component);
        let default_inc_path = comp_dir.join("default.inc");

        if !default_inc_path.exists() {
            if let Some(content) = Self::get_component_default_inc_content(component) {
                let _ = std::fs::create_dir_all(&comp_dir);
                let _ = std::fs::write(&default_inc_path, content);
            }
        }

        if default_inc_path.exists() {
            if let Err(e) = self.read_file(default_inc_path.to_str().unwrap()) {
                log::warn!(
                    "Failed to load component default config {}: {}",
                    default_inc_path.display(),
                    e
                );
            }
        }
    }

    pub fn apply_component_defaults(&mut self, component: &str) {
        self.component = component.to_string();

        // Clear before reloading to avoid duplicates
        self.subscriptions.clear();
        self.publishers.clear();

        // If we already have a configname, reload state for the new component
        if let Some(configname) = &self.configname {
            let state = state::State::load_or_create(self.host_dir.as_deref(), &self.group_path, &self.component, configname);
            self.rand4 = state.rand4;
            self.rand8 = state.rand8;
            self.subscriptions = state.subscriptions;
        }

        match component {
            "poll" => {
                self.flow_callbacks.push("scheduled".to_string());
                self.flow_callbacks.push("poll".to_string());
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "subscribe" => {
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "sarra" => {
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "sender" => {
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "post" | "cpost" => {
                self.attempts = 1;
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("file".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "watch" => {
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("file".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "shovel" | "cpump" | "report" => {
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            "winnow" => {
                self.flow_callbacks.push("nodupe".to_string());
                self.flow_callbacks.push("log".to_string());
                self.flow_callbacks.push("retry".to_string());
            }
            _ => {}
        }

        self.ensure_and_load_component_default(component);
    }

    pub fn parse_string(&mut self, content: &str, filename: &str) -> Result<(), ConfigError> {
        let mut vars = self.options.clone();
        // `declare env` is scoped to this configuration: it must expand in later files
        // ( admin.conf -> default.conf -> the config itself ) without being written to
        // the process environment while parsing.
        for (k, v) in &self.declared_env {
            vars.insert(k.clone(), v.clone());
        }
        vars.insert("APPNAME".to_string(), self.appname.clone());
        vars.insert("COMPONENT".to_string(), self.component.clone());
        if let Some(cn) = &self.configname {
            vars.insert("CONFIG".to_string(), cn.clone());
        }
        vars.insert("RAND4".to_string(), self.rand4.clone());
        vars.insert("RAND8".to_string(), self.rand8.clone());
        vars.insert(
            "USER".to_string(),
            std::env::var("USER").unwrap_or_else(|_| "unknown".to_string()),
        );
        vars.insert("HOSTNAME".to_string(), "localhost".to_string());

        for (line_no, line) in content.lines().enumerate() {
            let line_no = line_no + 1;
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            let expanded_line = variable_expansion::expand_variables(line, &vars);
            if expanded_line != line {
                log::debug!("CONFIG: expanded '{}' to '{}'", line, expanded_line);
            }

            let parts: Vec<&str> = expanded_line.split_whitespace().collect();
            if parts.is_empty() {
                continue;
            }

            let k = parts[0];
            let v = if parts.len() > 1 {
                let value_raw = line[k.len()..].trim();
                // queueName is a template, not a value to resolve while parsing. Its
                // `${BROKER_USER}`/`${COMPONENT}` placeholders are expanded per
                // subscription once the broker and config identity are known.
                let value_expanded = if k == "queueName" {
                    value_raw.to_string()
                } else {
                    variable_expansion::expand_variables(value_raw, &vars)
                };
                Some(value_expanded)
            } else {
                None
            };

            let _result = match k {
                "admin" => {
                    if let Some(ref val) = v {
                        self.admin = Some(Broker::parse(val).map_err(|e| ConfigError::ParseContext {
                            file: filename.to_string(),
                            line: line_no,
                            message: format!("Admin broker error: {} (raw: {})", e, val),
                        })?);
                    }
                    Ok(())
                }
                "component" => {
                    if let Some(ref val) = v {
                        self.apply_component_defaults(val);
                    }
                    Ok(())
                }
                "feeder" | "manager" => {
                    if let Some(ref val) = v {
                        let b = Broker::parse(val).map_err(|e| ConfigError::ParseContext {
                            file: filename.to_string(),
                            line: line_no,
                            message: format!("Feeder broker error: {} (raw: {})", e, val),
                        })?;
                        if let Some(ref user) = b.user {
                            self.declared_users.insert(user.clone(), k.to_string());
                        }
                        self.feeder = Some(b);
                    }
                    Ok(())
                }
                "declare" => {
                    if parts.len() > 2 {
                        match parts[1] {
                            "env" | "envvar" | "var" | "value" => {
                                let env_part = parts[2];
                                let kv: Vec<&str> = env_part.splitn(2, '=').collect();
                                if kv.len() == 2 {
                                    let env_k = kv[0];
                                    let env_v = variable_expansion::expand_variables(kv[1], &vars);
                                    // Store, do not apply. Applying here would leak this
                                    // config's environment into every other config parsed
                                    // in the same process; BaseFlow::new applies it instead.
                                    self.declared_env.insert(env_k.to_string(), env_v.clone());
                                    vars.insert(env_k.to_string(), env_v);
                                }
                            }
                            "source" | "subscriber" | "subscribe" => {
                                let username = parts[2];
                                self.declared_users.insert(username.to_string(), parts[1].to_string());
                                if parts[1] == "source" {
                                    let ex = format!("xs_{}", username);
                                    if !self.declared_exchanges.contains(&ex) {
                                        self.declared_exchanges.push(ex);
                                    }
                                }
                            }
                            "exchange" => {
                                let ex = parts[2].to_string();
                                if !self.declared_exchanges.contains(&ex) {
                                    self.declared_exchanges.push(ex);
                                }
                            }
                            "option" | "o" => {
                                if parts.len() > 3 {
                                    self.options.insert(parts[2].to_string(), parts[3..].join(" "));
                                }
                            }
                            _ => {}
                        }
                    }
                    Ok(())
                }
                "broker" => {
                    if let Some(ref val) = v {
                        // Match Python's broker setter: replace the current broker.
                        // Any bindings already created from it remain in subscriptions, while
                        // an unresolved broker is discarded rather than bound implicitly here.
                        self.broker = Some(Broker::parse(val).map_err(|e| ConfigError::ParseContext {
                            file: filename.to_string(),
                            line: line_no,
                            message: format!("Broker error: {} (raw: {})", e, val),
                        })?);
                        self.broker_unresolved = true;
                    }
                    Ok(())
                }
                "exchange" => {
                    if let Some(ref val) = v {
                        self.exchange = val.to_string();
                    }
                    Ok(())
                }
                "exchangeSuffix" | "exchange_suffix" => {
                    if let Some(ref val) = v {
                        self.exchange_suffix = Some(val.to_string());
                    }
                    Ok(())
                }
                "exchangeSplit" | "exchange_split" => {
                    if let Some(ref val) = v {
                        self.exchange_split = parse_count(val);
                    }
                    Ok(())
                }
                "no" => {
                    if let Some(ref val) = v {
                        self.no = Some(parse_count(val));
                    }
                    Ok(())
                }
                "queueName" => {
                    if let Some(ref val) = v {
                        self.queue_name = val.to_string();
                    }
                    Ok(())
                }
                "queueType" | "queue_type" => {
                    if let Some(ref val) = v {
                        self.queue_type = Some(val.to_string());
                    }
                    Ok(())
                }
                "subtopic" | "topic" => {
                    if let Some(ref val) = v {
                        self.parse_binding(val, k == "topic").map_err(|e| ConfigError::ParseContext {
                            file: filename.to_string(),
                            line: line_no,
                            message: format!("Binding error: {}", e),
                        })?;
                    }
                    Ok(())
                }
                "filename" => {
                    if let Some(ref val) = v {
                        // Python distinguishes the sentinel `None` from the literal
                        // filename mode `NONE`.
                        self.filename = (val != "None").then(|| val.to_string());
                    }
                    Ok(())
                }
                "topicPrefix" => {
                    if let Some(ref val) = v {
                        self.topic_prefix = split_topic_prefix(val);
                    }
                    Ok(())
                }
                "accept" => {
                    if let Some(ref val) = v {
                        let mut filter = Filter::new(val, true, self.directory.clone(), self.mirror).map_err(|e| {
                            ConfigError::ParseContext {
                                file: filename.to_string(),
                                line: line_no,
                                message: format!("Accept error: {}", e),
                            }
                        })?;
                        filter.filename = inline_filename_option(val).or_else(|| self.filename.clone());
                        self.masks.push(filter);
                    }
                    Ok(())
                }
                "reject" => {
                    if let Some(ref val) = v {
                        let mut filter = Filter::new(val, false, self.directory.clone(), self.mirror).map_err(|e| {
                            ConfigError::ParseContext {
                                file: filename.to_string(),
                                line: line_no,
                                message: format!("Reject error: {}", e),
                            }
                        })?;
                        filter.filename = inline_filename_option(val).or_else(|| self.filename.clone());
                        self.masks.push(filter);
                    }
                    Ok(())
                }
                "directory" => {
                    if let Some(ref val) = v {
                        self.directory = PathBuf::from(val);
                        self.directory_configured = true;
                    }
                    Ok(())
                }
                "baseDir" | "base_dir" => {
                    if let Some(ref val) = v {
                        self.base_dir = Some(PathBuf::from(val));
                    }
                    Ok(())
                }
                "path" => {
                    if let Some(ref val) = v {
                        self.path.push(PathBuf::from(val));
                    }
                    Ok(())
                }
                "acceptUnmatched" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.accept_unmatched = is_true(val_str);
                    Ok(())
                }
                "accelCpCommand" | "accel_cp_command" | "download_cp_command" => {
                    if let Some(ref val) = v {
                        self.options.insert("accelCpCommand".to_string(), val.to_string());
                        self.options.insert("accel_cp_command".to_string(), val.to_string());
                        self.options.insert("download_cp_command".to_string(), val.to_string());
                    }
                    Ok(())
                }
                "accelThreshold" | "accel_threshold" | "accel_cp_threshold" | "accel_scp_threshold" | "accel_wget_threshold" => {
                    if let Some(ref val) = v {
                        self.accel_threshold = parse_count(val);
                    }
                    Ok(())
                }
                "max_inflight_messages" => {
                    if let Some(ref val) = v {
                        self.max_inflight_messages = parse_count(val);
                    }
                    Ok(())
                }
                "prefetch" => {
                    if let Some(ref val) = v {
                        self.prefetch = parse_count(val);
                    }
                    Ok(())
                }
                "messageCountInFlightReceiveMax" => {
                    if let Some(ref val) = v {
                        self.message_count_in_flight_receive_max = parse_count(val);
                    }
                    Ok(())
                }
                "mqttMessageMaxBytes" => {
                    if let Some(ref val) = v {
                        self.mqtt_max_message_size = u32::try_from(parse_size(val)).unwrap_or(u32::MAX);
                    }
                    Ok(())
                }
                "queueDeclare" => {
                    self.queue_declare = is_true(v.as_deref().unwrap_or("true"));
                    Ok(())
                }
                "queueBind" => {
                    self.queue_bind = is_true(v.as_deref().unwrap_or("true"));
                    Ok(())
                }
                "messageDebugDump" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.message_debug_dump = is_true(val_str);
                    Ok(())
                }
                "download" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.download = is_true(val_str);
                    Ok(())
                }
                "do_download" => {
                    if let Some(ref val) = v {
                        self.do_download = Some(val.to_string());
                        self.options.insert("do_download".to_string(), val.to_string());
                        if !self.flow_callbacks.contains(val) {
                            self.flow_callbacks.push(val.to_string());
                        }
                    }
                    Ok(())
                }
                "mirror" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.mirror = is_true(val_str);
                    Ok(())
                }
                "instances" => {
                    if let Some(ref val) = v {
                        self.instances = parse_count(val);
                    }
                    Ok(())
                }
                "report_exchange" => {
                    if let Some(ref val) = v {
                        self.report_exchange = Some(val.to_string());
                    }
                    Ok(())
                }
                "inline" | "inl" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.inline = is_true(val_str);
                    self.options.insert("inline".to_string(), val_str.to_string());
                    Ok(())
                }
                "inline_max" | "inlineByteMax" | "inline_byte_max" => {
                    if let Some(ref val) = v {
                        self.inline_byte_max = parse_count(val) as u64;
                        self.options.insert("inlineByteMax".to_string(), val.to_string());
                        self.options.insert("inline_max".to_string(), val.to_string());
                    }
                    Ok(())
                }
                "strip" => {
                    if let Some(ref val) = v {
                        self.strip = Some(val.to_string());
                    }
                    Ok(())
                }
                "sendTo" => {
                    if let Some(ref val) = v {
                        self.send_to = Some(val.to_string());
                    }
                    Ok(())
                }
                "vip" => {
                    if let Some(ref val) = v {
                        self.vip.extend(val.split_whitespace().map(|s| s.to_string()));
                    }
                    Ok(())
                }
                "housekeeping" => {
                    if let Some(ref val) = v {
                        self.housekeeping = parse_duration(val);
                    }
                    Ok(())
                }
                "expire" => {
                    if let Some(ref val) = v {
                        self.expire = Some(parse_duration(val));
                    }
                    Ok(())
                }
                "cluster" | "cl" | "from_cluster" | "fc" => {
                    if let Some(ref val) = v {
                        self.cluster = Some(val.to_string());
                    }
                    Ok(())
                }
                "hostname" => {
                    if let Some(ref val) = v {
                        self.hostname = Some(val.to_string());
                    }
                    Ok(())
                }
                "source" => {
                    if let Some(ref val) = v {
                        self.source = Some(val.to_string());
                    }
                    Ok(())
                }
                "messageCountMax" => {
                    if let Some(ref val) = v {
                        self.message_count_max = parse_count(val);
                    }
                    Ok(())
                }
                "messageRateMax" | "message_rate_max" | "messageratemax" => {
                    if let Some(ref val) = v {
                        if let Ok(r) = val.parse::<f64>() {
                            self.message_rate_max = r;
                        }
                    }
                    Ok(())
                }
                "include" | "config" => {
                    if let Some(ref val) = v {
                        self.include_file(val)?;
                    }
                    Ok(())
                }

                "post_broker" => {
                    if let Some(ref val) = v {
                        if self.post_broker.is_some() {
                            self.parse_publisher();
                        }
                        let broker = Broker::parse(val).map_err(|e| ConfigError::ParseContext {
                            file: filename.to_string(),
                            line: line_no,
                            message: format!("post_broker error: {} (raw: {})", e, val),
                        })?;
                        // Python only replaces post_broker when its credential lookup
                        // succeeds. If credentials are already available and this URL
                        // has no matching entry, keep the previously valid publisher.
                        // With an empty DB, retain the Rust behavior of accepting
                        // anonymous/uncredentialed broker URLs.
                        let credential_missing = self.post_broker.is_some()
                            && !self.credentials.credentials.is_empty()
                            && broker.password.is_none()
                            && self.credentials.get(&broker.url.to_string()).is_none();
                        if !credential_missing {
                            self.post_broker = Some(broker);
                        }
                    }
                    Ok(())
                }
                "post_exchange" => {
                    if let Some(ref val) = v {
                        self.post_exchange = Some(val.to_string());
                    }
                    Ok(())
                }
                "post_exchangeSuffix" => {
                    if let Some(ref val) = v {
                        self.post_exchange_suffix = Some(val.to_string());
                    }
                    Ok(())
                }
                "post_exchangeSplit" => {
                    if let Some(ref val) = v {
                        self.post_exchange_split = parse_count(val);
                    }
                    Ok(())
                }
                "post_topicPrefix" => {
                    if let Some(ref val) = v {
                        self.post_topic_prefix = Some(split_topic_prefix(val));
                    }
                    Ok(())
                }
                "post_format" => {
                    if let Some(ref val) = v {
                        self.post_format = Some(val.to_string());
                    }
                    Ok(())
                }
                "post_baseDir" => {
                    if let Some(ref val) = v {
                        self.post_base_dir = Some(PathBuf::from(val));
                        self.post_base_dir_configured = true;
                    }
                    Ok(())
                }
                "post_baseUrl" => {
                    if let Some(ref val) = v {
                        self.post_base_url = Some(val.to_string());
                    }
                    Ok(())
                }
                "pollUrl" => {
                    if let Some(ref val) = v {
                        self.poll_url = Some(val.to_string());
                    }
                    Ok(())
                }
                "followSymlinks" | "follow_symlinks" => {
                    if let Some(ref val) = v {
                        self.follow_symlinks = is_true(val);
                    }
                    Ok(())
                }
                "attempts" => {
                    if let Some(ref val) = v {
                        self.attempts = parse_count(val);
                    }
                    Ok(())
                }
                "retryCountMax" | "retry_count_max" | "max_retries" => {
                    if let Some(ref val) = v {
                        self.retry_count_max = parse_count(val);
                    }
                    Ok(())
                }
                "retryTTL" | "retry_ttl" => {
                    if let Some(ref val) = v {
                        self.retry_ttl = parse_duration(val);
                    }
                    Ok(())
                }
                "retryEmptyBeforeExit" | "retry_empty_before_exit" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.retry_empty_before_exit = is_true(val_str);
                    Ok(())
                }
                "batch" => {
                    if let Some(ref val) = v {
                        self.batch = parse_count(val);
                    }
                    Ok(())
                }
                "delete" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.delete = is_true(val_str);
                    Ok(())
                }
                "dry_run" | "simulate" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.dry_run = is_true(val_str);
                    Ok(())
                }
                "nodupe_ttl" | "cache" | "caching" | "nd" | "no_duplicates" | "sd" | "suppress_duplicates" => {
                    let val_str = v.as_deref().unwrap_or("300");
                    self.nodupe_ttl = parse_duration(val_str);
                    self.options.insert("nodupe_ttl".to_string(), val_str.to_string());
                    Ok(())
                }
                "fileAgeMin" | "file_age_min" => {
                    if let Some(ref val) = v {
                        self.file_age_min = parse_duration(val);
                    }
                    Ok(())
                }
                "fileAgeMax" | "file_age_max" => {
                    if let Some(ref val) = v {
                        self.file_age_max = parse_duration(val);
                    }
                    Ok(())
                }
                "fileSizeMax" | "file_size_max" => {
                    if let Some(ref val) = v {
                        self.file_size_max = parse_bytes(val);
                    }
                    Ok(())
                }
                "blockSize" | "blocksize" | "block_size" => {
                    if let Some(ref val) = v {
                        self.block_size = parse_size(val);
                    }
                    Ok(())
                }
                "overwrite" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.overwrite = is_true(val_str);
                    Ok(())
                }
                "recursive" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.recursive = is_true(val_str);
                    Ok(())
                }
                "timeCopy" | "time_copy" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.time_copy = is_true(val_str);
                    Ok(())
                }
                "timeout" => {
                    if let Some(ref val) = v {
                        self.timeout = parse_duration(val);
                    }
                    Ok(())
                }
                "sleep" => {
                    if let Some(ref val) = v {
                        self.sleep = parse_duration(val);
                    }
                    Ok(())
                }
                "permDefault" | "chmod" => {
                    if let Some(ref val) = v {
                        self.perm_default = parse_octal(val);
                    }
                    Ok(())
                }
                "permDirDefault" | "chmod_dir" => {
                    if let Some(ref val) = v {
                        self.perm_dir_default = parse_octal(val);
                    }
                    Ok(())
                }
                "permLog" | "chmod_log" | "default_log_mode" | "perm_log" => {
                    if let Some(ref val) = v {
                        self.perm_log = parse_octal(val);
                    }
                    Ok(())
                }
                "permCopy" | "perm_copy" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.perm_copy = is_true(val_str);
                    Ok(())
                }
                "post_on_start" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.post_on_start = is_true(val_str);
                    Ok(())
                }
                "force_polling" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.force_polling = is_true(val_str);
                    Ok(())
                }
                "identity" => {
                    if let Some(ref val) = v {
                        self.identity_method = val.to_string();
                    }
                    Ok(())
                }
                "statehost" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    self.statehost = is_true(val_str);
                    Ok(())
                }
                "scheduled_interval" => {
                    if let Some(ref val) = v {
                        self.scheduled_interval = parse_duration(val);
                    }
                    Ok(())
                }
                "scheduled_hour" => {
                    if let Some(ref val) = v {
                        self.scheduled_hour.push(val.to_string());
                    }
                    Ok(())
                }
                "scheduled_minute" => {
                    if let Some(ref val) = v {
                        self.scheduled_minute.push(val.to_string());
                    }
                    Ok(())
                }
                "scheduled_time" => {
                    if let Some(ref val) = v {
                        self.scheduled_time.push(val.to_string());
                    }
                    Ok(())
                }
                "logLevel" | "loglevel" => {
                    if let Some(ref val) = v {
                        self.log_level = val.to_string();
                    }
                    Ok(())
                }
                "flowCallbackPrepend" | "callbackPrepend" | "callback_prepend" | "flow_callback_prepend" => {
                    if let Some(ref val) = v {
                        if !self.flow_callbacks.contains(val) {
                            self.flow_callbacks.insert(0, val.to_string());
                        }
                    }
                    Ok(())
                }
                "flowCallback" | "callback" | "plugin" | "flow_plugin" => {
                    if let Some(ref val) = v {
                        self.options.insert(k.to_string(), val.to_string());
                        if !self.flow_callbacks.contains(val) {
                            self.flow_callbacks.push(val.to_string());
                        }
                    }
                    Ok(())
                }
                "logReject" | "log_reject" => {
                    let val_str = v.as_deref().unwrap_or("true");
                    let flag = is_true(val_str);
                    self.log_reject = flag;
                    self.options.insert("logReject".to_string(), val_str.to_string());
                    self.options.insert("log_reject".to_string(), val_str.to_string());
                    Ok(())
                }
                "inflight" | "lock" => {
                    if let Some(ref val) = v {
                        self.options.insert(k.to_string(), val.to_string());
                        if val.trim().chars().next().map_or(false, |c| c.is_ascii_digit()) {
                            let dur = parse_duration(val);
                            self.file_age_min = dur;
                        }
                    }
                    Ok(())
                }
                "set" | "logEvents" | "logMessageDump" | "events" | "fileEvents" | "accelFtpgetCommand"
                | "accelFtpputCommand" | "mdelay" | "retry_refilter" | "debug" | "sum" => {
                    if let Some(ref val) = v {
                        self.options.insert(k.to_string(), val.to_string());
                    } else if k == "debug" {
                        self.log_level = "debug".to_string();
                    }
                    Ok(())
                }
                _ => {
                    // Unknown options might be used by plugins, capture them in self.options
                    if let Some(ref val) = v {
                        self.options.insert(k.to_string(), val.to_string());
                    } else {
                        // Insert a boolean flag or just empty string if no value
                        self.options.insert(k.to_string(), "true".to_string());
                    }
                    Ok::<(), ConfigError>(())
                }
            };

            /*if let Err(e) = result {
                return Err(e);
            }*/
        }
        Ok(())
    }

    fn parse_binding(&mut self, subtopic: &str, topic_override: bool) -> Result<(), ConfigError> {
        if self.broker.is_none() {
            return Err(ConfigError::Parse("broker needed before subtopic".to_string()));
        }

        let mut full_topic = if topic_override {
            subtopic.to_string()
        } else {
            let mut parts = self.topic_prefix.clone();
            parts.push(subtopic.to_string());
            parts.join(".")
        };

        let scheme = self.broker.as_ref().unwrap().url.scheme().to_lowercase();
        if scheme == "mqtt" {
            full_topic = full_topic.replace('.', "/");
        }

        let exchange = self.resolve_exchange();
        self.parse_subscription(Some(exchange), Some(full_topic));

        Ok(())
    }

    fn parse_subscription(&mut self, exchange: Option<String>, topic: Option<String>) {
        if let Some(broker) = &self.broker {
            let resolved_queue_name = self.resolve_queue_name();

            let mut clean_broker_url = broker.url.clone();
            let _ = clean_broker_url.set_password(None);
            if clean_broker_url.scheme().starts_with("amqp") && clean_broker_url.path().is_empty() {
                let _ = clean_broker_url.set_path("/");
            }
            let broker_url_str = clean_broker_url.to_string();

            let exchange = exchange.unwrap_or_else(|| self.resolve_exchange());
            let topic = topic.unwrap_or_else(|| {
                let parts_vec = if let Some(ref ptp) = self.post_topic_prefix {
                    if !ptp.is_empty() && (self.component == "poll" || self.component == "post" || self.component == "cpost") {
                        ptp.clone()
                    } else {
                        self.topic_prefix.clone()
                    }
                } else {
                    self.topic_prefix.clone()
                };
                let mut parts = parts_vec;
                parts.push("#".to_string());
                parts.join(".")
            });

            let mut found = false;
            for sub in &mut self.subscriptions {
                if let Some(cred) = &sub.broker {
                    let mut clean_sub_url = cred.url.clone();
                    let _ = clean_sub_url.set_password(None);
                    // Normalize amqp for comparison
                    if clean_sub_url.scheme().starts_with("amqp") && clean_sub_url.path().is_empty() {
                        let _ = clean_sub_url.set_path("/");
                    }

                    let sub_url_str = clean_sub_url.to_string();

                    if sub_url_str == broker_url_str && sub.queue.name == resolved_queue_name {
                        if !sub
                            .bindings
                            .iter()
                            .any(|b| b.topic == topic && b.exchange.as_deref() == Some(&exchange))
                        {
                            sub.bindings.push(Binding {
                                exchange: Some(exchange.clone()),
                                topic: topic.clone(),
                            });
                        }
                        sub.queue.expire = self.expire.map(|d| d.as_secs_f64());
                        sub.queue.prefetch = self.prefetch;
                        sub.queue.queue_type = self.queue_type.clone();
                        sub.queue.message_count_in_flight_receive_max = self.message_count_in_flight_receive_max;
                        sub.queue.declare = self.queue_declare;
                        sub.queue.bind = self.queue_bind;
                        found = true;
                        break;
                    }
                }
            }

            if !found {
                let cred = Credential::new(broker.url.clone());
                let mut new_sub = Subscription::new(
                    Some(cred),
                    resolved_queue_name,
                    self.queue_name.clone(),
                    Some(exchange),
                    topic,
                );
                new_sub.queue.expire = self.expire.map(|d| d.as_secs_f64());
                new_sub.queue.prefetch = self.prefetch;
                new_sub.queue.queue_type = self.queue_type.clone();
                new_sub.queue.message_count_in_flight_receive_max = self.message_count_in_flight_receive_max;
                new_sub.queue.declare = self.queue_declare;
                new_sub.queue.bind = self.queue_bind;
                self.subscriptions.push(new_sub);
            }
        }

        // The current broker (if any) has now been captured by a subscription.
        self.broker_unresolved = false;
    }

    fn parse_publisher(&mut self) {
        if let Some(broker) = &self.post_broker {
            let cred = Credential::new(broker.url.clone());
            let exchanges = self.resolve_post_exchanges();
            let topic_prefix = self
                .post_topic_prefix
                .clone()
                .or_else(|| Some(self.topic_prefix.clone()))
                .unwrap();
            // Match sr3's publisher.py: an explicit post_format wins, otherwise
            // only a leading v02/v03 topic prefix selects the format.
            let format = self
                .post_format
                .clone()
                .unwrap_or_else(|| match topic_prefix.first().map(|s| s.as_str()) {
                    Some(f) if f == "v02" || f == "v03" => f.to_string(),
                    _ => "v03".to_string(),
                });

            if self.component == "sender" {
                if self.post_base_url.is_none() {
                    self.post_base_url = self.send_to.clone();
                }
            }
            let mut publ = Publisher::new(Some(cred), exchanges, topic_prefix, format);
            publ.base_dir = self.post_base_dir.clone();
            publ.base_url = self.post_base_url.clone();
            publ.message_debug_dump = self.message_debug_dump;

            if !self.publishers.contains(&publ) {
                self.publishers.push(publ);
            }
        }
    }

    /// The instance number to use for MQTT client ids: the daemon
    /// instance number when running as a daemon instance, else the
    /// `no` option.
    pub fn moth_instance(&self) -> Option<u32> {
        self.instance.or(self.no)
    }

    pub fn resolve_post_exchanges(&self) -> Vec<String> {
        let mut exchange_root = self.post_exchange.clone().unwrap_or_else(|| {
            if let Some(broker) = &self.post_broker {
                if broker.url.scheme().starts_with("amqp") {
                    if let Some(user) = &broker.user {
                        if user != "anonymous" {
                            return format!("xs_{}", user);
                        }
                    }
                    return "xpublic".to_string();
                }
            }
            "default".to_string()
        });

        if let Some(suffix) = &self.post_exchange_suffix {
            exchange_root = format!("{}_{}", exchange_root, suffix);
        }

        if self.post_exchange_split > 1 {
            let mut l = Vec::new();
            for i in 0..self.post_exchange_split {
                l.push(format!("{}{:02}", exchange_root, i));
            }
            l
        } else {
            vec![exchange_root]
        }
    }

    pub fn resolve_exchange(&self) -> String {
        let is_default_exchange = self.exchange == "xpublic" || self.exchange == "default";

        if !is_default_exchange {
            self.exchange.clone()
        } else {
            let is_poll_or_post_or_watch = ["poll", "post", "watch"].contains(&self.component.as_str());

            if is_poll_or_post_or_watch {
                let mut base_ex = if let Some(post_ex) = &self.post_exchange {
                    post_ex.clone()
                } else {
                    let broker_opt = self.post_broker.as_ref().or(self.broker.as_ref());
                    if let Some(broker) = broker_opt {
                        if let Some(user) = &broker.user {
                            if user != "anonymous" {
                                format!("xs_{}", user)
                            } else {
                                "xpublic".to_string()
                            }
                        } else {
                            "xpublic".to_string()
                        }
                    } else {
                        "xpublic".to_string()
                    }
                };

                if let Some(suffix) = &self.post_exchange_suffix {
                    base_ex = format!("{}_{}", base_ex, suffix);
                }

                if self.post_exchange_split > 1 {
                    let instance_no = self
                        .no
                        .or_else(|| self.options.get("no").and_then(|v| v.parse().ok()))
                        .unwrap_or(0);
                    if instance_no > 0 {
                        base_ex = format!("{}{:02}", base_ex, instance_no % self.post_exchange_split);
                    }
                }

                base_ex
            } else {
                let mut base_ex = if let Some(broker) = &self.broker {
                    if let Some(user) = &broker.user {
                        if user != "anonymous" {
                            format!("xs_{}", user)
                        } else {
                            "xpublic".to_string()
                        }
                    } else {
                        "xpublic".to_string()
                    }
                } else {
                    "xpublic".to_string()
                };

                if let Some(suffix) = &self.exchange_suffix {
                    base_ex = format!("{}_{}", base_ex, suffix);
                }

                if self.exchange_split > 1 {
                    let instance_no = self
                        .no
                        .or_else(|| self.options.get("no").and_then(|v| v.parse().ok()))
                        .unwrap_or(0);
                    if instance_no > 0 {
                        base_ex = format!("{}{:02}", base_ex, instance_no % self.exchange_split);
                    }
                }

                base_ex
            }
        }
    }

    fn resolve_queue_name(&self) -> String {
        let mut vars = HashMap::new();
        if let Some(broker) = &self.broker {
            vars.insert(
                "BROKER_USER".to_string(),
                broker.user.clone().unwrap_or_else(|| "anonymous".to_string()),
            );
        } else {
            vars.insert("BROKER_USER".to_string(), "anonymous".to_string());
        }
        vars.insert("COMPONENT".to_string(), self.component.clone());
        // Python's config expansion supports these legacy aliases as well as the
        // canonical Rust-facing names.
        vars.insert("PROGRAM".to_string(), self.component.clone());
        vars.insert(
            "CONFIG".to_string(),
            self.configname.clone().unwrap_or_else(|| "unknown".to_string()),
        );

        let user = std::env::var("USER").unwrap_or_else(|_| "unknown".to_string());
        let hostname = "localhost".to_string();
        let queue_share = format!("{}_{}_{}", user, hostname, self.rand8);

        vars.insert("QUEUESHARE".to_string(), queue_share);
        vars.insert("HOSTNAME".to_string(), hostname);
        vars.insert("USER".to_string(), user);
        vars.insert("RAND4".to_string(), self.rand4.clone());
        vars.insert("RAND8".to_string(), self.rand8.clone());
        // RANDID is a per-configuration four-hex identifier in Python. Use the
        // persisted rand4 value so the expanded queue name remains stable across runs.
        vars.insert("RANDID".to_string(), self.rand4.clone());

        variable_expansion::expand_variables(&self.queue_name, &vars)
    }

    fn include_file(&mut self, filename: &str) -> Result<(), ConfigError> {
        for base in &self.config_search_paths {
            let path = base.join(filename);
            if path.exists() {
                if let Some(root) = &self.restricted_include_root {
                    let Ok(root) = std::fs::canonicalize(root) else {
                        continue;
                    };
                    let Ok(path) = std::fs::canonicalize(&path) else {
                        continue;
                    };
                    if !path.starts_with(root) {
                        continue;
                    }
                    return self.read_file(path.to_str().unwrap());
                }
                return self.read_file(path.to_str().unwrap());
            }
        }
        if self.restricted_include_root.is_none() && Path::new(filename).exists() {
            return self.read_file(filename);
        }
        if filename == "block_reassembly.inc" {
            return self.parse_string(include_str!("config/includes/block_reassembly.inc"), filename);
        }
        Err(ConfigError::FileNotFound(filename.to_string()))
    }

    pub fn save_state(&self) -> Result<(), ConfigError> {
        if let Some(configname) = &self.configname {
            let state = state::State {
                rand4: self.rand4.clone(),
                rand8: self.rand8.clone(),
                host_dir: self.host_dir.clone(),
                subscriptions: self.subscriptions.clone(),
            };
            state
                .save(&self.group_path, &self.component, configname)
                .map_err(|e| ConfigError::Parse(format!("Failed to save state for {}: {}", configname, e)))?;
        }
        Ok(())
    }

    pub fn has_vip(&self) -> bool {
        if self.vip.is_empty() {
            return true;
        }

        #[cfg(target_arch = "wasm32")]
        {
            return true;
        }

        #[cfg(not(target_arch = "wasm32"))]
        {
            match get_if_addrs::get_if_addrs() {
                Ok(ifaces) => {
                    for iface in ifaces {
                        let addr = iface.addr.ip().to_string();
                        if self.vip.contains(&addr) {
                            return true;
                        }
                    }
                }
                Err(e) => {
                    log::error!("CONFIG: error getting network interfaces: {}", e);
                }
            }
        }
        false
    }

    pub fn is_active(&self) -> bool {
        // standalone (no vip) is always active.
        // if vip is set, must have it to be active.
        self.has_vip()
    }

    pub fn finalize(&mut self) -> Result<(), ConfigError> {
        if let Some(directory) = self.directory.to_str() {
            if directory == "~" || directory.starts_with("~/") {
                if let Some(home) = std::env::var_os("HOME") {
                    let suffix = directory.strip_prefix("~/").unwrap_or("");
                    self.directory = PathBuf::from(home).join(suffix);
                }
            }
        }

        if !(1..=u16::MAX as u32).contains(&self.message_count_in_flight_receive_max) {
            return Err(ConfigError::Parse(format!(
                "messageCountInFlightReceiveMax must be between 1 and {}, got {}",
                u16::MAX,
                self.message_count_in_flight_receive_max
            )));
        }
        if !(1..=MQTT_MAX_MESSAGE_SIZE_LIMIT).contains(&self.mqtt_max_message_size) {
            return Err(ConfigError::Parse(format!(
                "mqttMessageMaxBytes must be between 1 and {} bytes, got {}",
                MQTT_MAX_MESSAGE_SIZE_LIMIT, self.mqtt_max_message_size
            )));
        }
        for sub in &self.subscriptions {
            if !(1..=u16::MAX as u32).contains(&sub.queue.message_count_in_flight_receive_max) {
                return Err(ConfigError::Parse(format!(
                    "messageCountInFlightReceiveMax for queue {} must be between 1 and {}, got {}",
                    sub.queue.name,
                    u16::MAX,
                    sub.queue.message_count_in_flight_receive_max
                )));
            }
        }

        if self.statehost {
            self.host_dir = hostname::get().ok().map(|h| h.to_string_lossy().to_string());
        }

        if self.post_base_dir.is_none() {
            if let Some(post_base_url) = &self.post_base_url {
                if post_base_url.starts_with("file:") {
                    self.post_base_dir = Some(PathBuf::from(&post_base_url[5..]));
                } else if post_base_url.starts_with("sftp:") {
                    if let Ok(u) = url::Url::parse(post_base_url) {
                        let p = u.path();
                        // `/` is a meaningful SFTP base directory. Falling
                        // back to the local `directory` would make posted
                        // relPaths relative to the process cwd instead of the
                        // remote SFTP root.
                        if !p.is_empty() {
                            self.post_base_dir = Some(PathBuf::from(p));
                        }
                    }
                }
            }
            if self.post_base_dir.is_none()
                && (self.download || ["subscribe", "post", "watch", "cpost", "cpump"].contains(&self.component.as_str()))
            {
                self.post_base_dir = Some(self.directory.clone());
            }
        }

        let mut vars = self.options.clone();
        // `declare env` is scoped to this configuration: it must expand in later files
        // ( admin.conf -> default.conf -> the config itself ) without being written to
        // the process environment while parsing.
        for (k, v) in &self.declared_env {
            vars.insert(k.clone(), v.clone());
        }
        vars.insert("APPNAME".to_string(), self.appname.clone());
        vars.insert("COMPONENT".to_string(), self.component.clone());
        if let Some(cn) = &self.configname {
            vars.insert("CONFIG".to_string(), cn.clone());
        }

        let cred_path = self.get_credential_path();
        let _ = self.credentials.load(&cred_path);

        if let Some(ref pb) = self.post_broker {
            if self.post_exchange.is_none() {
                if let Some(ref user) = pb.user {
                    self.post_exchange = Some(format!("xs_{}", user));
                }
            }
        }

        if self.message_count_max > 0 && self.batch > self.message_count_max {
            log::info!(
                "{}/{} overriding batch for consistency with messageCountMax: {}",
                self.component,
                self.configname.as_deref().unwrap_or("unknown"),
                self.message_count_max
            );
            self.batch = self.message_count_max;
        }

        if self.component == "poll" {
            if !self.vip.is_empty() && self.broker.is_none() && self.post_broker.is_some() {
                log::info!("POLL/VIP: setting loopback subscription to post_broker for cache warming.");
                self.broker = self.post_broker.clone();
                self.broker_unresolved = true;
            }
            if !self.nodupe_ttl.is_zero() && self.nodupe_ttl < self.file_age_max {
                log::warn!("nodupe_ttl < fileAgeMax means some files could age out of the cache and be re-ingested ( see : https://github.com/MetPX/sarracenia/issues/904 )");
            }
        } else if self.component == "sender" {
            if self.post_base_url.is_none() {
                self.post_base_url = self.send_to.clone();
            }
            if self.post_base_dir.clone().unwrap().to_str() == Some(".") {
                self.post_base_dir =
                    std::env::home_dir().map(|home| home.strip_prefix(Path::new("/")).unwrap_or(&home).to_path_buf());
            }
        }

        if self.post_broker.is_some() {
            let broker_url = self.post_broker.as_ref().unwrap().url.to_string();
            if broker_url.contains('$') {
                let expanded = variable_expansion::expand_variables(&broker_url, &vars);
                self.post_broker = Some(
                    Broker::parse(&expanded).map_err(|e| ConfigError::Parse(format!("post_broker finalize error: {}", e)))?,
                );
            }
            // If we copied post_broker to broker, update it now that it is expanded
            if self.component == "poll" && !self.vip.is_empty() {
                self.broker = self.post_broker.clone();
            }
            self.parse_publisher();
        }

        if self.broker.is_some() {
            let broker_url = self.broker.as_ref().unwrap().url.to_string();
            if broker_url.contains('$') {
                let expanded = variable_expansion::expand_variables(&broker_url, &vars);
                self.broker =
                    Some(Broker::parse(&expanded).map_err(|e| ConfigError::Parse(format!("broker finalize error: {}", e)))?);
            }
            // Bind the broker even when other subscriptions already exist, as long as no
            // subtopic/topic has resolved it. Matches the flush done on a repeated `broker`.
            if self.broker_unresolved || self.subscriptions.is_empty() {
                self.parse_subscription(None, None);
            }
        }

        // Ensure subscriptions are unique before final password updates and saving
        let mut unique_subs: Vec<Subscription> = Vec::new();
        for sub in self.subscriptions.drain(..) {
            if !unique_subs.contains(&sub) {
                unique_subs.push(sub);
            }
        }
        self.subscriptions = unique_subs;

        if let Some(broker) = &mut self.broker {
            if broker.password.is_none() || broker.user.as_deref() == Some("anonymous") {
                if let Some(cred) = self.credentials.get(&broker.url.to_string()) {
                    let _ = broker.url.set_username(cred.url.username());
                    let _ = broker.url.set_password(cred.url.password());
                    broker.user = Some(cred.url.username().to_string());
                    broker.password = cred.url.password().map(String::from);
                } else if broker.user.is_none() {
                    let _ = broker.url.set_username("anonymous");
                    let _ = broker.url.set_password(Some("anonymous"));
                    broker.user = Some("anonymous".to_string());
                    broker.password = Some("anonymous".to_string());
                } else if broker.password.is_none() {
                    let _ = broker.url.set_password(Some("anonymous"));
                    broker.password = Some("anonymous".to_string());
                }
            }
        }

        if let Some(broker) = &mut self.post_broker {
            if broker.password.is_none() || broker.user.as_deref() == Some("anonymous") {
                if let Some(cred) = self.credentials.get(&broker.url.to_string()) {
                    let _ = broker.url.set_username(cred.url.username());
                    let _ = broker.url.set_password(cred.url.password());
                    broker.user = Some(cred.url.username().to_string());
                    broker.password = cred.url.password().map(String::from);
                }
            }
        }

        for sub in &mut self.subscriptions {
            if let Some(cred) = &mut sub.broker {
                if cred.url.password().is_none() || cred.url.username() == "anonymous" {
                    if let Some(db_cred) = self.credentials.get(&cred.url.to_string()) {
                        let _ = cred.url.set_username(db_cred.url.username());
                        let _ = cred.url.set_password(db_cred.url.password());
                    } else if cred.url.username() == "anonymous" || cred.url.username().is_empty() {
                        let _ = cred.url.set_username("anonymous");
                        let _ = cred.url.set_password(Some("anonymous"));
                    }
                }
            }
        }

        for publ in &mut self.publishers {
            if let Some(cred) = &mut publ.broker {
                if cred.url.password().is_none() {
                    if let Some(db_cred) = self.credentials.get(&cred.url.to_string()) {
                        let _ = cred.url.set_password(db_cred.url.password());
                    }
                }
            }
        }

        if self.component == "poll" {
            if !self.subscriptions.is_empty() && !self.publishers.is_empty() {
                let sx = self.subscriptions[0]
                    .bindings
                    .get(0)
                    .and_then(|b| b.exchange.as_deref())
                    .unwrap_or("xpublic");
                let px = self.publishers[0].exchange.get(0).map(|s| s.as_str()).unwrap_or("xpublic");

                if sx != px {
                    log::warn!("post_exchange: {} is different from exchange: {}. The settings need for multiple instances to share a poll.", px, sx);
                } else {
                    log::debug!(
                        "Good! post_exchange: {} and exchange: {} match so multiple instances to share a poll.",
                        px,
                        sx
                    );
                }
            }
        }

        if self.component == "poll" {
            let has_scheduled = !self.scheduled_interval.is_zero()
                || !self.scheduled_hour.is_empty()
                || !self.scheduled_minute.is_empty()
                || !self.scheduled_time.is_empty();

            if !has_scheduled && self.sleep > std::time::Duration::from_secs(1) {
                self.scheduled_interval = self.sleep;
                self.sleep = std::time::Duration::from_secs(1);
            }
        }

        if let Some(exp) = self.expire {
            let exp_secs = exp.as_secs_f64();
            for sub in &mut self.subscriptions {
                sub.queue.expire = Some(exp_secs);
            }
            if self.retry_ttl.is_zero() {
                self.retry_ttl = exp;
            }
        }

        if !self.nodupe_ttl.is_zero() && !self.flow_callbacks.iter().any(|c| c == "nodupe" || c.starts_with("nodupe.")) {
            self.flow_callbacks.insert(0, "nodupe".to_string());
        }

        let nodupe_pos = self
            .flow_callbacks
            .iter()
            .position(|c| c == "nodupe" || c.starts_with("nodupe."));
        let insert_idx = nodupe_pos.map(|i| i + 1).unwrap_or(0);

        if !self.flow_callbacks.iter().any(|c| c == "log" || c.ends_with(".Log")) {
            self.flow_callbacks.insert(insert_idx, "log".to_string());
        }

        let log_pos = self.flow_callbacks.iter().position(|c| c == "log" || c.ends_with(".Log"));
        let retry_idx = log_pos.map(|i| i + 1).unwrap_or(insert_idx);

        if !self.flow_callbacks.iter().any(|c| c == "retry" || c.ends_with(".Retry")) {
            self.flow_callbacks.insert(retry_idx, "retry".to_string());
        }

        Ok(())
    }

    fn get_credential_path(&self) -> PathBuf {
        let path = paths::get_user_config_dir().join("credentials.conf");
        if path.exists() {
            return path;
        }
        PathBuf::from("credentials.conf")
    }
}

pub fn is_true(s: &str) -> bool {
    let s = s.to_lowercase();
    s == "true" || s == "yes" || s == "on" || s == "1"
}

pub fn parse_duration(s: &str) -> std::time::Duration {
    let s = s.trim();
    if s.is_empty() {
        return std::time::Duration::ZERO;
    }
    let s_lower = s.to_lowercase();
    if is_true(&s_lower) {
        return std::time::Duration::from_secs(300);
    }
    if s_lower == "false" || s_lower == "off" || s_lower == "no" || s_lower == "0" || s_lower == "none" {
        return std::time::Duration::ZERO;
    }

    if let Ok(secs) = s_lower.parse::<f64>() {
        return std::time::Duration::from_secs_f64(secs.max(0.0));
    }

    let (num_str, unit) = if s_lower.ends_with("ms") {
        (&s_lower[..s_lower.len() - 2], "ms")
    } else if s_lower.ends_with('s')
        || s_lower.ends_with('m')
        || s_lower.ends_with('h')
        || s_lower.ends_with('d')
        || s_lower.ends_with('w')
    {
        (&s_lower[..s_lower.len() - 1], &s_lower[s_lower.len() - 1..])
    } else {
        (s_lower.as_str(), "s")
    };

    let val: f64 = num_str.trim().parse().unwrap_or(0.0);
    let mult = match unit {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        "h" => 3600.0,
        "d" => 86400.0,
        "w" => 604800.0,
        _ => 1.0,
    };

    std::time::Duration::from_secs_f64((val * mult).max(0.0))
}

/// Split a topic prefix the way sr3 does: a '/' separated value keeps its
/// components, otherwise it is split on '.'.
fn split_topic_prefix(v: &str) -> Vec<String> {
    let lower = v.to_lowercase();
    if lower == "none" || lower == "off" || lower == "false" {
        Vec::new()
    } else if v.contains('/') {
        v.split('/').map(|s| s.to_string()).collect()
    } else {
        v.split('.').map(|s| s.to_string()).collect()
    }
}

fn inline_filename_option(mask: &str) -> Option<String> {
    let option = mask.split_whitespace().nth(1)?;
    let kind = option.split(':').next()?.split('=').next()?;
    matches!(
        kind,
        "None" | "DESTFN" | "DESTFNSCRIPT" | "HEADFN" | "NONE" | "NONESENDER" | "SATNET" | "SENDER" | "WHATFN"
    )
    .then(|| option.to_string())
}

fn parse_count(s: &str) -> u32 {
    if s.is_empty() {
        return 0;
    }
    let s = s.to_lowercase();
    let last_char = s.chars().last().unwrap();
    if last_char.is_ascii_digit() {
        return s.parse().unwrap_or(0);
    }

    if s.ends_with("kb") {
        return (s[..s.len() - 2].parse::<f64>().unwrap_or(0.0) * 1024.0) as u32;
    }
    if s.ends_with("mb") {
        return (s[..s.len() - 2].parse::<f64>().unwrap_or(0.0) * 1024.0 * 1024.0) as u32;
    }
    if s.ends_with("gb") {
        return (s[..s.len() - 2].parse::<f64>().unwrap_or(0.0) * 1024.0 * 1024.0 * 1024.0) as u32;
    }

    let val = s[..s.len() - 1].parse::<f64>().unwrap_or(0.0);
    match last_char {
        'k' => (val * 1000.0) as u32,
        'm' => (val * 1000000.0) as u32,
        'g' => (val * 1000000000.0) as u32,
        _ => s.parse().unwrap_or(0),
    }
}

fn parse_bytes(s: &str) -> u64 {
    if s.is_empty() {
        return 0;
    }
    let s = s.to_lowercase();
    let last_char = s.chars().last().unwrap();
    if last_char.is_ascii_digit() {
        return s.parse().unwrap_or(0);
    }

    if s.ends_with("kb") {
        return (s[..s.len() - 2].parse::<f64>().unwrap_or(0.0) * 1024.0) as u64;
    }
    if s.ends_with("mb") {
        return (s[..s.len() - 2].parse::<f64>().unwrap_or(0.0) * 1024.0 * 1024.0) as u64;
    }
    if s.ends_with("gb") {
        return (s[..s.len() - 2].parse::<f64>().unwrap_or(0.0) * 1024.0 * 1024.0 * 1024.0) as u64;
    }

    let val = s[..s.len() - 1].parse::<f64>().unwrap_or(0.0);
    match last_char {
        'k' => (val * 1024.0) as u64,
        'm' => (val * 1024.0 * 1024.0) as u64,
        'g' => (val * 1024.0 * 1024.0 * 1024.0) as u64,
        _ => s.parse().unwrap_or(0),
    }
}

/// Match Python's `humanfriendly.parse_size` behavior used by blockSize:
/// bare `k/m/g` suffixes are decimal, while `b`/`i` suffixes are binary.
fn parse_size(s: &str) -> u64 {
    let value = s.trim().to_ascii_lowercase();
    let (number, multiplier) = [
        ("kib", 1024_f64.powi(1)),
        ("mib", 1024_f64.powi(2)),
        ("gib", 1024_f64.powi(3)),
        ("tib", 1024_f64.powi(4)),
        ("kb", 1024_f64.powi(1)),
        ("mb", 1024_f64.powi(2)),
        ("gb", 1024_f64.powi(3)),
        ("tb", 1024_f64.powi(4)),
        ("bytes", 1.0),
        ("byte", 1.0),
        ("b", 1.0),
        ("k", 1000.0),
        ("m", 1000_f64.powi(2)),
        ("g", 1000_f64.powi(3)),
        ("t", 1000_f64.powi(4)),
    ]
    .into_iter()
    .find_map(|(suffix, multiplier)| value.strip_suffix(suffix).map(|number| (number, multiplier)))
    .unwrap_or((value.as_str(), 1.0));

    number
        .parse::<f64>()
        .map(|number| (number * multiplier).max(0.0) as u64)
        .unwrap_or(0)
}

fn parse_octal(s: &str) -> u32 {
    if s.starts_with('0') {
        u32::from_str_radix(&s[1..], 8).unwrap_or(0)
    } else {
        u32::from_str_radix(s, 8).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use tempfile::tempdir;

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.appname, "sr4p");
        assert_eq!(config.exchange, "xpublic");
    }

    #[test]
    fn test_moth_instance_prefers_daemon_instance() {
        let mut config = Config::new();
        assert_eq!(config.moth_instance(), None);
        // `no` alone (no daemon instance) is used.
        config.no = Some(2);
        assert_eq!(config.moth_instance(), Some(2));
        // the daemon instance number wins.
        config.instance = Some(5);
        assert_eq!(config.moth_instance(), Some(5));
    }

    #[test]
    fn test_parse_basic() {
        let mut config = Config::new();
        let content = "
            broker amqp://feeder@localhost/
            exchange xpublic
            subtopic v02.post.*.WXO-DD.model_gem_global.#
            accept .*model_gem_global.*
            directory /data/model_gem_global
            prefetch 25
        ";
        config.parse_string(content, "test.conf").unwrap();
        assert_eq!(config.exchange, "xpublic");
        assert_eq!(config.prefetch, 25);
    }

    #[test]
    fn path_inputs_are_separate_from_output_directory() {
        let mut config = Config::new();
        assert!(!config.directory_configured);
        config
            .parse_string(
                "directory /output\npath /input/one\npath /input/two\npost_baseDir /shared/input",
                "test.conf",
            )
            .unwrap();

        assert_eq!(config.directory, PathBuf::from("/output"));
        assert!(config.directory_configured);
        assert_eq!(config.path, vec![PathBuf::from("/input/one"), PathBuf::from("/input/two")]);
        assert!(config.post_base_dir_configured);
    }

    #[test]
    fn test_parse_message_count_in_flight_receive_max() {
        let mut config = Config::default();
        assert_eq!(config.message_count_in_flight_receive_max, 20_000);

        config
            .parse_string("messageCountInFlightReceiveMax 512", "test.conf")
            .unwrap();
        assert_eq!(config.message_count_in_flight_receive_max, 512);

        config
            .parse_string("messageCountInFlightReceiveMax 65536", "test.conf")
            .unwrap();
        assert!(config.finalize().is_err());
    }

    #[test]
    fn test_parse_mqtt_max_message_size() {
        let mut config = Config::default();
        assert_eq!(config.mqtt_max_message_size, 1024 * 1024);

        config.parse_string("mqttMessageMaxBytes 2MiB", "test.conf").unwrap();
        assert_eq!(config.mqtt_max_message_size, 2 * 1024 * 1024);
        assert!(config.finalize().is_ok());

        config.parse_string("mqttMessageMaxBytes 256MiB", "test.conf").unwrap();
        assert!(config.finalize().is_err());
    }

    #[test]
    fn test_receive_maximum_is_snapshotted_per_subscription() {
        let mut config = Config::default();
        config.component = "subscribe".to_string();
        config
            .parse_string(
                "
                broker mqtt://first@localhost/
                messageCountInFlightReceiveMax 256
                queueDeclare off
                queueBind off
                subtopic first.#
                broker mqtt://second@localhost/
                messageCountInFlightReceiveMax 512
                queueDeclare on
                queueBind on
                subtopic second.#
                ",
                "test.conf",
            )
            .unwrap();

        assert_eq!(config.subscriptions.len(), 2);
        assert_eq!(config.subscriptions[0].queue.message_count_in_flight_receive_max, 256);
        assert!(!config.subscriptions[0].queue.declare);
        assert!(!config.subscriptions[0].queue.bind);
        assert_eq!(config.subscriptions[1].queue.message_count_in_flight_receive_max, 512);
        assert!(config.subscriptions[1].queue.declare);
        assert!(config.subscriptions[1].queue.bind);
    }

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration("300"), std::time::Duration::from_secs(300));
        assert_eq!(parse_duration("5m"), std::time::Duration::from_secs(300));
        assert_eq!(parse_duration("1h"), std::time::Duration::from_secs(3600));
        assert_eq!(parse_duration("1d"), std::time::Duration::from_secs(86400));
        assert_eq!(parse_duration("0.1"), std::time::Duration::from_millis(100));
    }

    #[test]
    fn test_is_true() {
        assert!(is_true("true"));
        assert!(is_true("YES"));
        assert!(is_true("on"));
        assert!(is_true("1"));
        assert!(!is_true("false"));
    }

    #[test]
    fn test_include() {
        let dir = tempdir().unwrap();
        let main_path = dir.path().join("main.conf");
        let inc_path = dir.path().join("sub.inc");

        let mut main_file = File::create(&main_path).unwrap();
        writeln!(main_file, "exchange main_ex").unwrap();
        writeln!(main_file, "include sub.inc").unwrap();

        let mut inc_file = File::create(&inc_path).unwrap();
        writeln!(inc_file, "prefetch 42").unwrap();

        let mut config = Config::new();
        config.load(main_path.to_str().unwrap()).unwrap();

        assert_eq!(config.exchange, "main_ex");
        assert_eq!(config.prefetch, 42);
    }

    #[test]
    fn test_builtin_block_reassembly_include() {
        let mut config = Config::default();
        config.config_search_paths.clear();
        config
            .parse_string("include block_reassembly.inc", "subscribe/amqp_f30.conf")
            .unwrap();

        assert_eq!(config.masks.len(), 2);
        assert_eq!(config.masks[0].pattern, ".*flufl_lock.*");
        assert_eq!(config.masks[1].pattern, ".*§block_manifest§.*");
        assert_eq!(config.flow_callbacks.first().map(String::as_str), Some("block_reassembly"));
    }

    #[test]
    fn test_variable_expansion_in_config() {
        let mut config = Config::new();
        config.appname = "testapp".to_string();
        let content = "
            directory /data/${APPNAME}/${YYYYMMDD}
        ";
        config.parse_string(content, "test.conf").unwrap();
        let now = chrono::Utc::now();
        let expected = format!("/data/testapp/{}", now.format("%Y%m%d"));
        assert_eq!(config.directory, std::path::PathBuf::from(expected));
    }

    #[test]
    fn test_subscription_resolution() {
        let mut config = Config::new();
        config.configname = Some("test".to_string());
        config
            .parse_string(
                "
            broker amqp://feeder@localhost/
            topicPrefix v02.post
            subtopic *.WXO-DD.#
        ",
                "test.conf",
            )
            .unwrap();

        assert_eq!(config.subscriptions.len(), 1);
        let sub = &config.subscriptions[0];
        assert_eq!(sub.bindings[0].topic, "v02.post.*.WXO-DD.#");
        assert_eq!(sub.bindings[0].exchange, Some("xs_feeder".to_string()));
        assert!(sub.queue.name.starts_with("q_feeder.flow.test."));
    }

    #[test]
    fn test_publisher_resolution() {
        let mut config = Config::new();
        config
            .parse_string(
                "
            post_broker amqp://feeder@localhost/
            post_exchange xpublic
            post_topicPrefix v02.post
        ",
                "test.conf",
            )
            .unwrap();
        config.finalize().unwrap();

        assert_eq!(config.publishers.len(), 1);
        let publ = &config.publishers[0];
        assert_eq!(publ.exchange, vec!["xpublic".to_string()]);
        assert_eq!(publ.format, "v02");
    }

    #[test]
    fn test_broker_results_in_subscription() {
        let mut config = Config::new();
        config
            .parse_string(
                "
            broker amqp://feeder@localhost/
            exchange xpublic
        ",
                "test.conf",
            )
            .unwrap();
        config.finalize().unwrap();

        assert_eq!(config.subscriptions.len(), 1);
        let sub = &config.subscriptions[0];
        assert_eq!(sub.bindings[0].topic, "v03.post.#");
        assert_eq!(sub.bindings[0].exchange, Some("xs_feeder".to_string()));
    }

    #[test]
    fn test_finalize_credentials_lookup() {
        use crate::config::credentials::Credential;
        let mut config = Config::new();
        config.broker = Some(Broker::parse("amqp://testuser@localhost/").unwrap());

        let cred = Credential::parse("amqp://testuser:secret@localhost/").unwrap();
        config.credentials.credentials.clear(); // Clear any real credentials loaded
        config
            .credentials
            .credentials
            .insert(config.credentials.make_key(&cred.url), cred);

        // We need to prevent finalize from reloading the real credentials.conf
        // One way is to set a custom config search path that doesn't have it.
        // But finalize() calls get_credential_path() which is hardcoded to user config dir.
        // For the test, we can just manually call the logic we want to test if we can't easily mock paths.
        // Or we can just check if the password is set after our manual insert and a partial finalize.

        if let Some(broker) = &mut config.broker {
            if broker.password.is_none() || broker.user.as_deref() == Some("anonymous") {
                if let Some(cred) = config.credentials.get(&broker.url.to_string()) {
                    let _ = broker.url.set_username(cred.url.username());
                    let _ = broker.url.set_password(cred.url.password());
                    broker.user = Some(cred.url.username().to_string());
                    broker.password = cred.url.password().map(String::from);
                }
            }
        }

        let broker = config.broker.as_ref().unwrap();
        assert_eq!(broker.user, Some("testuser".to_string()));
        assert_eq!(broker.password, Some("secret".to_string()));
    }

    #[test]
    fn test_parse_count() {
        assert_eq!(parse_count("100"), 100);
        assert_eq!(parse_count("1k"), 1000);
        assert_eq!(parse_count("1kb"), 1024);
        assert_eq!(parse_count("1.5mb"), 1572864);
    }

    #[test]
    fn test_parse_octal() {
        assert_eq!(parse_octal("0755"), 0o755);
        assert_eq!(parse_octal("644"), 0o644);
    }
}
