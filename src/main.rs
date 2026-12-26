//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use anyhow::Result;
use axum::{
    extract::Query,
    routing::{get, post},
    Json, Router,
};
use clap::{Parser, Subcommand};
use sr4p::config::{detect_group_path, paths};
use sr4p::flow::{sender::SenderFlow, subscribe::SubscribeFlow, Flow, Worklist};
use sr4p::ui::{ConfigInfo, IoBackend, NativeBackend};
use sr4p::utils::{detect_component, is_process_running, resolve_patterns, setup_logging, stop_instances, StopTarget};
use sr4p::Config;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use tower_http::cors::CorsLayer;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Set log level (debug, info, warn, error)
    #[arg(long, global = true, alias = "logLevel")]
    log_level: Option<String>,

    /// Enable debug logging (alias for --log_level debug)
    #[arg(long, global = true)]
    debug: bool,

    /// Local config directory, or ssh://[user@]host[:port][/absolute/path] for remote configs
    #[arg(long = "configDir", global = true, alias = "config_dir")]
    config_dir: Option<PathBuf>,

    /// Confirm you want to do something dangerous (required when operating on multiple configs)
    #[arg(long = "dangerWillRobinson", global = true, default_value_t = 0)]
    danger_will_robinson: usize,

    /// Overwrite existing v3 configurations when converting
    #[arg(long, global = true)]
    wololo: bool,

    /// Maximum number of messages to process before exiting
    #[arg(long = "messageCountMax", global = true)]
    message_count_max: Option<usize>,

    /// Maximum message rate in messages per second
    #[arg(long = "messageRateMax", global = true, alias = "message_rate_max")]
    message_rate_max: Option<f64>,

    /// Declare users as well as exchanges and queues
    #[arg(long, global = true)]
    users: bool,
}

#[derive(Subcommand)]
enum Commands {
    /// Show the resolved configuration
    Show {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Run a flow in the foreground
    Foreground {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Start flow instances as daemons; a group directory selects all nested configs
    Start {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Stop flow instances; a group directory selects all nested configs
    Stop {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Show flow status; a group directory selects all nested configs
    Status {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Enable flow instance(s)
    Enable {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Disable flow instance(s)
    Disable {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Stop and cleanup flow instances and broker resources
    Cleanup {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
        #[arg(long = "dangerWillRobinson", default_value_t = 0)]
        danger_will_robinson: usize,
    },
    /// Remove flow configurations and files
    Remove {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
        #[arg(long = "dangerWillRobinson", default_value_t = 0)]
        danger_will_robinson: usize,
    },
    /// Edit the configuration file(s)
    Edit {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Declare exchanges, queues, and bindings on the broker; retry broker failures indefinitely
    Declare {
        /// Path or pattern to the configuration file(s)
        config_patterns: Vec<String>,
    },
    /// Run native GUI to manage data flow configurations
    View,
    /// A web server to manage data flow configurations with a browser
    #[command(name = "webui")]
    WebUi {
        /// Port to run the web server on
        #[arg(long, default_value_t = 8080)]
        port: u16,
    },
    /// Post/Announce specific files
    Post {
        /// Path or pattern to the configuration file(s)
        #[arg(short, long)]
        config_patterns: Vec<String>,

        /// Files to announce
        files: Vec<String>,
    },
    /// Internal command to run a specific daemon instance
    RunInstance {
        component: String,
        config_file: String,
        instance: u32,
    },
    /// Convert old v2 (sarra) configurations to v3 format
    Convert {
        /// Configurations to convert (e.g. watch/f40.conf)
        configs: Vec<String>,
    },
    Sanity {},
}

fn get_user_declaration_hosts(cfg: &Config, admins: &std::collections::HashMap<String, sr4p::broker::Broker>) -> Vec<String> {
    let mut hs = std::collections::HashSet::new();
    // User declarations are applied on admin/feeder brokers only. A flow's
    // subscription or publisher brokers may be remote public services; their
    // host must not inherit users from the local admin.conf.
    if let Some(b) = &cfg.admin {
        if let Some(h) = b.url.host_str() {
            hs.insert(h.to_string());
        }
    }
    if let Some(b) = &cfg.feeder {
        if let Some(h) = b.url.host_str() {
            hs.insert(h.to_string());
        }
    }

    if hs.is_empty() {
        admins.keys().cloned().collect()
    } else {
        hs.into_iter().collect()
    }
}

async fn declare_rabbitmq_user(admin_broker: &sr4p::broker::Broker, username: &str, password: &str, role: &str) -> Result<()> {
    let client = reqwest::Client::new();
    let hostname = admin_broker.url.host_str().unwrap_or("localhost");
    let port = if admin_broker.url.scheme() == "amqps" { 15671 } else { 15672 };
    let scheme = if admin_broker.url.scheme() == "amqps" {
        "https"
    } else {
        "http"
    };

    let base_url = format!("{}://{}:{}", scheme, hostname, port);
    let admin_user = admin_broker.url.username();
    let admin_pass = admin_broker.url.password().unwrap_or("");

    sr4p::info!(
        "Declaring user {} with role {} on broker {}",
        username,
        role,
        admin_broker.redacted()
    );

    // 1. Put user
    let user_url = format!("{}/api/users/{}", base_url, username);
    let tags = if role == "admin" { "administrator" } else { "" };
    let user_body = serde_json::json!({
        "password": password,
        "tags": tags
    });

    let res = client
        .put(&user_url)
        .basic_auth(admin_user, Some(admin_pass))
        .json(&user_body)
        .send()
        .await?;

    if !res.status().is_success() {
        let err_text = res.text().await?;
        anyhow::bail!("Failed to declare user {}: {} {}", username, user_url, err_text);
    }

    // 2. Put permissions
    let (c, w, r) = match role {
        "admin" | "feeder" | "manager" => (".*".to_string(), ".*".to_string(), ".*".to_string()),
        "source" => (
            format!("^q_{}.*|^xs_{}.*", username, username),
            format!("^q_{}.*|^xs_{}.*", username, username),
            format!("^q_{}.*|^x[lrs]_{}.*|^x.*public$", username, username),
        ),
        "subscribe" | "subscriber" => (
            format!("^q_{}.*", username),
            format!("^q_{}.*|^xs_{}$", username, username),
            format!("^q_{}.*|^x[lrs]_{}.*|^x.*public$", username, username),
        ),
        _ => (".*".to_string(), ".*".to_string(), ".*".to_string()),
    };

    let vhost = "/"; // SR3 defaults to / for global user declarations
    let permissions_url = format!("{}/api/permissions/{}/{}", base_url, urlencoding::encode(vhost), username);
    let permissions_body = serde_json::json!({
        "configure": c,
        "write": w,
        "read": r
    });

    let res = client
        .put(&permissions_url)
        .basic_auth(admin_user, Some(admin_pass))
        .json(&permissions_body)
        .send()
        .await?;

    if !res.status().is_success() {
        let err_text = res.text().await?;
        anyhow::bail!("Failed to declare permissions for {}: {}", username, err_text);
    }

    Ok(())
}

struct DeclarationPlan {
    loaded_configs: Vec<(String, String, Config)>,
    users: Vec<(String, String, String, sr4p::broker::Broker)>,
    admin_exchanges: Vec<(String, sr4p::broker::Broker, std::time::Duration)>,
}

fn prepare_declaration(config_patterns: &[String], declare_users: bool) -> Result<DeclarationPlan> {
    let configs = resolve_patterns(config_patterns.to_vec(), "subscribe");
    if configs.is_empty() && !config_patterns.is_empty() {
        anyhow::bail!("No configuration files matched the declaration request.");
    }

    // Resolve each config once. All declaration passes and retries use this
    // snapshot, including its queue names and persisted random identifiers.
    let mut loaded_configs = Vec::with_capacity(configs.len());
    for config_file in &configs {
        let component = detect_component(config_file);
        let mut config = Config::new();
        config.apply_component_defaults(&component);
        config
            .load(config_file)
            .map_err(|e| anyhow::anyhow!("Failed to load {}: {}", config_file, e))?;
        config
            .finalize()
            .map_err(|e| anyhow::anyhow!("Failed to finalize {}: {}", config_file, e))?;
        loaded_configs.push((config_file.clone(), component, config));
    }

    // `declare --users` is also used during host setup before any flow configs
    // have been installed. In that case, the global admin config still carries
    // the user declarations to apply.
    let global_config = if loaded_configs.is_empty() {
        Some(Config::new())
    } else {
        None
    };
    let configs_for_metadata: Vec<&Config> = loaded_configs
        .iter()
        .map(|(_, _, config)| config)
        .chain(global_config.iter())
        .collect();

    let mut admins = std::collections::HashMap::new();
    for config in &configs_for_metadata {
        if let Some(admin) = &config.admin {
            let host = admin.url.host_str().unwrap_or("localhost").to_string();
            admins.insert(host, admin.clone());
        }
        if let Some(feeder) = &config.feeder {
            let host = feeder.url.host_str().unwrap_or("localhost").to_string();
            admins.entry(host).or_insert_with(|| feeder.clone());
        }
    }

    let mut cred_db = sr4p::config::credentials::CredentialDb::new();
    let cred_file = paths::get_user_config_dir().join("credentials.conf");
    if let Err(e) = cred_db.load(&cred_file) {
        log::warn!("Failed to load credentials from {}: {}", cred_file.display(), e);
    }
    for admin in admins.values_mut() {
        if admin.url.password().is_none() {
            if let Some(credential) = cred_db.get(&admin.url.to_string()) {
                if let Some(password) = credential.url.password() {
                    let _ = admin.url.set_password(Some(password));
                }
            }
        }
    }

    let mut unique_users = std::collections::HashSet::new();
    let mut unique_exchanges = std::collections::HashMap::new();
    for config in &configs_for_metadata {
        for (username, role) in &config.declared_users {
            for host in get_user_declaration_hosts(config, &admins) {
                unique_users.insert((username.clone(), host, role.clone()));
            }
        }
        for exchange in &config.declared_exchanges {
            if let Some(admin) = &config.admin {
                unique_exchanges
                    .entry((exchange.clone(), admin.url.host_str().unwrap_or("localhost").to_string()))
                    .or_insert(config.timeout);
            } else if let Some(feeder) = &config.feeder {
                unique_exchanges
                    .entry((exchange.clone(), feeder.url.host_str().unwrap_or("localhost").to_string()))
                    .or_insert(config.timeout);
            }
        }
    }

    let mut users = Vec::new();
    if declare_users {
        for (username, host, role) in unique_users {
            let Some(admin) = admins.get(&host) else {
                log::warn!(
                    "No admin broker found for host {}, skipping user declaration for {}",
                    host,
                    username
                );
                continue;
            };
            let dummy_url = format!("amqp://{}@{}/", username, host);
            let Some(credential) = cred_db.get(&dummy_url) else {
                log::warn!(
                    "No password found for user {} on {}, skipping user declaration.",
                    username,
                    host
                );
                continue;
            };
            let password = credential.url.password().unwrap_or("");
            users.push((username, password.to_string(), role, admin.clone()));
        }
    }

    let mut admin_exchanges = Vec::new();
    for ((exchange, host), timeout) in unique_exchanges {
        let broker = admins
            .get(&host)
            .ok_or_else(|| anyhow::anyhow!("No admin broker found for exchange {} on host {}", exchange, host))?;
        admin_exchanges.push((exchange, broker.clone(), timeout));
    }

    Ok(DeclarationPlan {
        loaded_configs,
        users,
        admin_exchanges,
    })
}

async fn declare_until_success(config_patterns: Vec<String>, declare_users: bool) -> Result<()> {
    let plan = prepare_declaration(&config_patterns, declare_users)?;
    let mut flows: Vec<Option<Box<dyn Flow>>> = std::iter::repeat_with(|| None).take(plan.loaded_configs.len()).collect();
    let mut users_done = vec![false; plan.users.len()];
    let mut admin_exchanges_done = vec![false; plan.admin_exchanges.len()];
    let mut publisher_exchanges_done = vec![false; plan.loaded_configs.len()];
    let mut queues_done = vec![false; plan.loaded_configs.len()];
    let mut bindings_done = vec![false; plan.loaded_configs.len()];
    let mut retry_delay = std::time::Duration::from_secs(1);
    const MAX_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(60);

    loop {
        let mut failures = Vec::new();

        for (index, (username, password, role, admin)) in plan.users.iter().enumerate() {
            if users_done[index] {
                continue;
            }
            match declare_rabbitmq_user(admin, username, password, role).await {
                Ok(()) => users_done[index] = true,
                Err(e) => failures.push(format!("user {}: {:#}", username, e)),
            }
        }

        for (index, (exchange, broker, timeout)) in plan.admin_exchanges.iter().enumerate() {
            if admin_exchanges_done[index] {
                continue;
            }
            let host = broker.url.host_str().unwrap_or("localhost");
            let declaration = match sr4p::moth::MothFactory::new_with_timeout(broker, false, *timeout).await {
                Ok(mut moth) => {
                    let result = moth.declare_exchange(exchange, "topic").await;
                    let _ = moth.close().await;
                    result
                }
                Err(e) => Err(e),
            };
            match declaration {
                Ok(()) => admin_exchanges_done[index] = true,
                Err(e) => failures.push(format!("admin exchange {} on {}: {:#}", exchange, host, e)),
            }
        }

        if users_done.iter().any(|done| !done) || admin_exchanges_done.iter().any(|done| !done) {
            retry_declarations_after_failure(&failures, &mut retry_delay, MAX_RETRY_DELAY).await;
            continue;
        }

        // Pass 1: every publisher exchange across every flow. Successful
        // configs are remembered; retries only revisit configs that failed.
        for (index, (config_file, component, config)) in plan.loaded_configs.iter().enumerate() {
            if publisher_exchanges_done[index] {
                continue;
            }
            if flows[index].is_none() {
                match build_declaration_flow(component, config.clone()) {
                    Ok(flow) => flows[index] = Some(flow),
                    Err(e) => {
                        failures.push(format!("build {}: {:#}", config_file, e));
                        continue;
                    }
                }
            }
            let flow = flows[index].as_mut().expect("flow was built above");
            match flow.connect_exchanges().await {
                Ok(()) => publisher_exchanges_done[index] = true,
                Err(e) => {
                    failures.push(format!("publisher exchanges for {}: {:#}", config_file, e));
                    if let Some(flow) = flows[index].take() {
                        if let Err(close_error) = flow.shutdown().await {
                            log::warn!("Failed to close declaration flow {}: {:#}", config_file, close_error);
                        }
                    }
                }
            }
        }
        if publisher_exchanges_done.iter().any(|done| !done) {
            retry_declarations_after_failure(&failures, &mut retry_delay, MAX_RETRY_DELAY).await;
            continue;
        }

        // Pass 2: all queues, only after every publisher exchange exists.
        for (index, (config_file, component, config)) in plan.loaded_configs.iter().enumerate() {
            if queues_done[index] {
                continue;
            }
            if flows[index].is_none() {
                match build_declaration_flow(component, config.clone()) {
                    Ok(flow) => flows[index] = Some(flow),
                    Err(e) => {
                        failures.push(format!("build {}: {:#}", config_file, e));
                        continue;
                    }
                }
            }
            let flow = flows[index].as_mut().expect("flow was built above");
            match flow.config().save_state() {
                Ok(()) => match flow.declare_queues().await {
                    Ok(()) => queues_done[index] = true,
                    Err(e) => failures.push(format!("queues for {}: {:#}", config_file, e)),
                },
                Err(e) => failures.push(format!("state for {}: {}", config_file, e)),
            }
            if !queues_done[index] {
                if let Some(flow) = flows[index].take() {
                    if let Err(close_error) = flow.shutdown().await {
                        log::warn!("Failed to close declaration flow {}: {:#}", config_file, close_error);
                    }
                }
            }
        }
        if queues_done.iter().any(|done| !done) {
            retry_declarations_after_failure(&failures, &mut retry_delay, MAX_RETRY_DELAY).await;
            continue;
        }

        // Pass 3: all bindings, only after every queue exists.
        for (index, (config_file, component, config)) in plan.loaded_configs.iter().enumerate() {
            if bindings_done[index] {
                continue;
            }
            if flows[index].is_none() {
                match build_declaration_flow(component, config.clone()) {
                    Ok(flow) => flows[index] = Some(flow),
                    Err(e) => {
                        failures.push(format!("build {}: {:#}", config_file, e));
                        continue;
                    }
                }
            }
            let flow = flows[index].as_mut().expect("flow was built above");
            match flow.declare_bindings().await {
                Ok(()) => bindings_done[index] = true,
                Err(e) => failures.push(format!("bindings for {}: {:#}", config_file, e)),
            }
            if let Some(flow) = flows[index].take() {
                if let Err(close_error) = flow.shutdown().await {
                    log::warn!("Failed to close declaration flow {}: {:#}", config_file, close_error);
                }
            }
        }

        if bindings_done.iter().all(|done| *done) {
            for (config_file, _, _) in &plan.loaded_configs {
                println!("Declaration complete for {}.", config_file);
            }
            return Ok(());
        }
        retry_declarations_after_failure(&failures, &mut retry_delay, MAX_RETRY_DELAY).await;
    }
}

fn build_declaration_flow(component: &str, config: Config) -> Result<Box<dyn Flow>> {
    match component {
        "sender" => SenderFlow::new(config).map(|flow| Box::new(flow) as Box<dyn Flow>),
        _ => SubscribeFlow::new(config).map(|flow| Box::new(flow) as Box<dyn Flow>),
    }
}

async fn retry_declarations_after_failure(
    failures: &[String],
    retry_delay: &mut std::time::Duration,
    max_retry_delay: std::time::Duration,
) {
    if failures.is_empty() {
        sr4p::error!("Declaration is incomplete; retrying in {} seconds.", retry_delay.as_secs());
    } else {
        for failure in failures {
            sr4p::error!("Declaration pending: {}", failure);
        }
        sr4p::error!("Retrying pending declarations in {} seconds.", retry_delay.as_secs());
    }
    tokio::time::sleep(*retry_delay).await;
    *retry_delay = (*retry_delay * 2).min(max_retry_delay);
}

async fn cleanup_config(config_file: &str) -> Option<PathBuf> {
    let comp = detect_component(config_file);
    let mut config = Config::new();
    config.apply_component_defaults(&comp);
    let config_loaded = config.load(config_file).is_ok() && config.finalize().is_ok();

    let config_name = if config_loaded {
        config.configname.clone()
    } else {
        std::path::Path::new(config_file)
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
    };
    let group_path = if config.group_path.is_empty() {
        detect_group_path(config_file)
    } else {
        config.group_path.clone()
    };

    let state_dir = paths::get_config_state_dir(
        config.host_dir.as_deref(),
        &group_path,
        &comp,
        config_name.as_deref().unwrap_or("unknown"),
    );
    let state_file = state_dir.join("instances_expected");
    if state_file.exists() {
        let _ = std::fs::remove_file(state_file);
    }

    let subscriptions_json = state_dir.join("subscriptions.json");
    if subscriptions_json.exists() {
        if let Err(e) = std::fs::remove_file(&subscriptions_json) {
            log::error!("Failed to remove {}: {}", subscriptions_json.display(), e);
        } else {
            sr4p::info!("Removed {}", subscriptions_json.display());
        }
    }

    let dot_state_json = state_dir.join(".state.json");
    if dot_state_json.exists() {
        if let Err(e) = std::fs::remove_file(&dot_state_json) {
            log::error!("Failed to remove {}: {}", dot_state_json.display(), e);
        } else {
            sr4p::info!("Removed {}", dot_state_json.display());
        }
    }

    let mut stopped_count = 0;
    let instances = if config_loaded { config.instances } else { 1 };
    for i in 1..=100 {
        if let Some(pid_file) =
            paths::find_grouped_pid_filename(config.host_dir.as_deref(), &group_path, &comp, config_name.as_deref(), i)
        {
            if let Ok(pid_str) = std::fs::read_to_string(&pid_file) {
                if let Ok(pid) = pid_str.trim().parse::<i32>() {
                    if is_process_running(pid) {
                        unsafe {
                            libc::kill(pid, libc::SIGTERM);
                        }
                        stopped_count += 1;
                    }
                }
            }
            let _ = std::fs::remove_file(pid_file);
        } else if i > instances {
            break;
        }
    }
    if stopped_count > 0 {
        println!("Stopped {} instance(s) of {}.", stopped_count, config_file);
    }

    if config_loaded {
        match comp.as_str() {
            "sender" => {
                let mut flow = match SenderFlow::new(config) {
                    Ok(f) => f,
                    Err(e) => {
                        log::error!("cannot clean up {}: {:#}", config_file, e);
                        return None;
                    }
                };
                if let Err(e) = flow.connect_full(false, false).await {
                    log::warn!("Failed to connect for cleanup of {}: {}", config_file, e);
                } else {
                    if let Err(e) = flow.cleanup().await {
                        log::error!("Failed to cleanup broker resources for {}: {}", config_file, e);
                    }
                    let _ = flow.shutdown().await;
                }
            }
            _ => {
                let mut flow = match SubscribeFlow::new(config) {
                    Ok(f) => f,
                    Err(e) => {
                        log::error!("cannot clean up {}: {:#}", config_file, e);
                        return None;
                    }
                };
                if let Err(e) = flow.connect_full(false, false).await {
                    log::warn!("Failed to connect for cleanup of {}: {}", config_file, e);
                } else {
                    if let Err(e) = flow.cleanup().await {
                        log::error!("Failed to cleanup broker resources for {}: {}", config_file, e);
                    }
                    let _ = flow.shutdown().await;
                }
            }
        }
    }

    Some(state_dir)
}

/// Pass a flow that would not build through the logger, then hand it back.
///
/// `sr4p start` launches `run-instance` with stderr on `/dev/null`, and
/// `setup_logging_with_perm(Some(log_file))` chains only the log file.  So the
/// message Rust prints when `main` returns an `Err` reaches nobody at all, and
/// a flow that dies on a missing plugin looks exactly like one that never
/// started.  `{:#}` on an `anyhow::Error` prints the whole chain.
fn log_unbuildable_flow(e: anyhow::Error) -> anyhow::Error {
    log::error!("{:#}", e);
    e
}

fn config_display_name(group_path: &str, component: &str, config_name: &str) -> String {
    if group_path.is_empty() {
        format!("{}/{}", component, config_name)
    } else {
        format!("{}/{}/{}", group_path, component, config_name)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if let Some(ref config_dir) = cli.config_dir {
        paths::set_config_dir_override(config_dir.clone());
    }

    let log_level = if cli.debug {
        log::LevelFilter::Debug
    } else {
        match cli.log_level.as_deref().unwrap_or("info").to_lowercase().as_str() {
            "debug" => log::LevelFilter::Debug,
            "info" => log::LevelFilter::Info,
            "warn" => log::LevelFilter::Warn,
            "error" => log::LevelFilter::Error,
            _ => log::LevelFilter::Info,
        }
    };

    let wololo = cli.wololo;
    let danger_will_robinson = cli.danger_will_robinson;

    match cli.command {
        Commands::Show { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");
            for config_file in configs {
                log::debug!("Resolved config: {}", config_file);
                let component = detect_component(&config_file);
                let mut config = Config::new();
                config.apply_component_defaults(&component);
                match config.load(&config_file) {
                    Ok(_) => {
                        if let Err(e) = config.finalize() {
                            log::error!("Failed to finalize {}: {}", config_file, e);
                            continue;
                        }
                        let json = serde_json::to_string_pretty(&config)?;
                        println!("--- Configuration: {} ---\n{}\n", config_file, json);
                    }
                    Err(e) => log::error!("Failed to load {}: {}", config_file, e),
                }
            }
        }
        Commands::Foreground { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");
            if configs.len() > 1 {
                anyhow::bail!("Foreground only supports one configuration at a time. Found: {:?}", configs);
            }
            if configs.is_empty() {
                anyhow::bail!("No configuration found matching pattern.");
            }

            let config_file = &configs[0];
            let component = detect_component(config_file);
            let mut config = Config::new();
            config.apply_component_defaults(&component);
            config.load(config_file)?;
            if let Some(m) = cli.message_count_max {
                config.message_count_max = m as u32;
            }
            if let Some(r) = cli.message_rate_max {
                config.message_rate_max = r;
            }

            config.finalize()?;

            let state_dir = paths::get_config_state_dir(
                config.host_dir.as_deref(),
                &config.group_path,
                &component,
                config.configname.as_deref().unwrap_or("unknown"),
            );
            if state_dir.join("disabled").exists() {
                anyhow::bail!("Config {} is disabled. It must be enabled before running.", config_file);
            }

            // Save state for foreground run
            config.save_state()?;

            let is_interactive = (component == "post" || component == "cpost") && config.sleep.is_zero();

            let pid_file = if !is_interactive {
                let p = paths::get_grouped_pid_filename(
                    config.host_dir.as_deref(),
                    &config.group_path,
                    &component,
                    config.configname.as_deref(),
                    1,
                );
                if let Some(parent) = p.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                if let Ok(mut f) = std::fs::File::create(&p) {
                    let _ = write!(f, "{}", std::process::id());
                }
                Some(p)
            } else {
                None
            };

            let token = tokio_util::sync::CancellationToken::new();
            let token_clone = token.clone();
            tokio::spawn(async move {
                tokio::signal::ctrl_c().await.expect("Failed to listen for ctrl_c");
                sr4p::info!("Ctrl+C received, shutting down gracefully...");
                token_clone.cancel();
            });

            let res = match component.as_str() {
                "sender" => {
                    let mut flow = SenderFlow::new(config)?;
                    flow.connect_full(true, true).await?;
                    flow.run_with_shutdown(token).await
                }
                "subscribe" | "shovel" | "post" | "sarra" | "report" | "poll" | "watch" | "winnow" | "cpost" | "cpump" => {
                    let mut flow = SubscribeFlow::new(config)?;
                    flow.connect().await?;
                    flow.run_with_shutdown(token).await
                }
                _ => anyhow::bail!("Unsupported component: {}", component),
            };

            if let Some(ref p) = pid_file {
                let _ = std::fs::remove_file(p);
            }
            if let Err(ref e) = res {
                sr4p::error!("Foreground failed: {:?}", e);
            }
            res?;
        }
        Commands::Start { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");
            let exe = std::env::current_exe()?;

            for config_file in configs {
                let comp = detect_component(&config_file);

                let mut config = Config::new();
                config.apply_component_defaults(&comp);
                if let Err(e) = config.load(&config_file) {
                    log::error!("Failed to load {}: {}", config_file, e);
                    continue;
                }
                if let Err(e) = config.finalize() {
                    log::error!("Failed to finalize {}: {}", config_file, e);
                    continue;
                }

                // Skip interactive components for start command unless sleep > 0
                let is_interactive = (comp == "post" || comp == "cpost") && config.sleep.is_zero();
                if is_interactive {
                    sr4p::info!("Skipping start for interactive component: {} ({})", comp, config_file);
                    continue;
                }

                let state_dir = paths::get_config_state_dir(
                    config.host_dir.as_deref(),
                    &config.group_path,
                    &comp,
                    config.configname.as_deref().unwrap_or("unknown"),
                );
                if state_dir.join("disabled").exists() {
                    log::error!("Config {} is disabled. It must be enabled before starting.", config_file);
                    continue;
                }

                // Save state for daemon run
                if let Err(e) = config.save_state() {
                    log::error!("Failed to save state for {}: {}", config_file, e);
                    continue;
                }

                let num_instances = config.instances;
                std::fs::create_dir_all(&state_dir)?;
                let state_file = state_dir.join("instances_expected");
                let mut f = std::fs::File::create(state_file)?;
                write!(f, "{}", num_instances)?;

                for i in 1..=num_instances {
                    let log_file = paths::get_grouped_log_filename(
                        config.host_dir.as_deref(),
                        &config.group_path,
                        &comp,
                        config.configname.as_deref(),
                        i,
                    );
                    if let Some(parent) = log_file.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }

                    if let Some(pid_file) = paths::find_grouped_pid_filename(
                        config.host_dir.as_deref(),
                        &config.group_path,
                        &comp,
                        config.configname.as_deref(),
                        i,
                    ) {
                        if let Ok(pid_str) = std::fs::read_to_string(&pid_file) {
                            if let Ok(pid) = pid_str.trim().parse::<i32>() {
                                if is_process_running(pid) {
                                    continue;
                                }
                            }
                        }
                    }

                    let mut cmd = Command::new(&exe);
                    cmd.arg("run-instance").arg(&comp).arg(&config_file).arg(i.to_string());

                    if cli.debug {
                        cmd.arg("--debug");
                    }
                    if let Some(ref ll) = cli.log_level {
                        cmd.arg("--logLevel").arg(ll);
                    }
                    if let Some(ref cd) = cli.config_dir {
                        cmd.arg("--configDir").arg(cd);
                    }

                    cmd.stdout(std::process::Stdio::null());
                    cmd.stderr(std::process::Stdio::null());
                    cmd.stdin(std::process::Stdio::null());

                    cmd.spawn()?;
                }
                println!("Started {} instance(s) of {} as daemons.", num_instances, config_file);
            }
        }
        Commands::Stop { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");

            // Collect every instance of every configuration before signalling any of
            // them: stop_instances() signals the whole fleet first and only then waits
            // ( see sr4p::utils::stop_instances ). Stopping configuration by
            // configuration gave each one a fresh budget while the ones already
            // signalled were still winding down, so a poster could be dead for seconds
            // before the subscriber that feeds it was even asked to stop -- and
            // whatever was written in between was announced by nobody.
            let mut per_config: Vec<(String, Vec<StopTarget>)> = Vec::new();

            for config_file in configs {
                let comp = detect_component(&config_file);
                let mut config = Config::new();
                config.apply_component_defaults(&comp);
                if let Err(_) = config.load(&config_file) {
                    continue;
                }
                if let Err(_) = config.finalize() {
                    continue;
                }

                let config_name = config.configname.as_deref();

                let state_dir = paths::get_config_state_dir(
                    config.host_dir.as_deref(),
                    &config.group_path,
                    &comp,
                    config_name.unwrap_or("unknown"),
                );
                let state_file = state_dir.join("instances_expected");
                if state_file.exists() {
                    let _ = std::fs::remove_file(state_file);
                }

                let mut targets: Vec<StopTarget> = Vec::new();

                for i in 1..=100 {
                    if let Some(pid_file) =
                        paths::find_grouped_pid_filename(config.host_dir.as_deref(), &config.group_path, &comp, config_name, i)
                    {
                        if let Ok(pid_str) = std::fs::read_to_string(&pid_file) {
                            if let Ok(pid) = pid_str.trim().parse::<i32>() {
                                if is_process_running(pid) {
                                    targets.push(StopTarget {
                                        pid,
                                        pid_file: Some(pid_file.clone()),
                                    });
                                } else {
                                    let _ = std::fs::remove_file(pid_file);
                                }
                            }
                        }
                    } else if i > config.instances {
                        break;
                    }
                }

                // Also check for strays matching this component/config
                let strays = sr4p::utils::find_stray_processes();
                for stray in strays {
                    if stray.component.as_deref() == Some(&comp)
                        && stray.group_path.as_deref() == Some(config.group_path.as_str())
                        && stray.config_file.as_deref() == config_name
                    {
                        let p_i32 = stray.pid as i32;
                        if !targets.iter().any(|t| t.pid == p_i32) && is_process_running(p_i32) {
                            targets.push(StopTarget {
                                pid: p_i32,
                                pid_file: None,
                            });
                        }
                    }
                }

                per_config.push((config_file, targets));
            }

            // One pass over the whole fleet: SIGTERM everything, wait for all of it
            // together, SIGKILL what is left, then clear the pid files.
            let fleet: Vec<StopTarget> = per_config.iter().flat_map(|(_, targets)| targets.iter().cloned()).collect();

            stop_instances(
                &fleet,
                is_process_running,
                |pid, sig| unsafe {
                    libc::kill(pid, sig);
                },
                |duration| tokio::time::sleep(duration),
            )
            .await;

            for (config_file, targets) in &per_config {
                if targets.is_empty() {
                    println!("No running instances found for {}.", config_file);
                } else {
                    println!("Stopped {} instance(s) of {}.", targets.len(), config_file);
                }
            }
        }
        Commands::Status { config_patterns } => {
            setup_logging(log_level, None)?;
            let mut configs = resolve_patterns(config_patterns, "subscribe");
            configs.sort_by_key(|config_file| {
                (
                    detect_group_path(config_file),
                    detect_component(config_file),
                    std::path::Path::new(config_file)
                        .file_stem()
                        .map(|stem| stem.to_string_lossy().to_string())
                        .unwrap_or_default(),
                )
            });

            if configs.is_empty() {
                println!("No configurations found in {}", paths::get_user_config_dir().display());
                return Ok(());
            }

            println!(
                "{:<35} {:<10} {:<10} {:<10} {:<10}",
                "Component/Config", "State", "Processes", "Msg/s", "Last HK"
            );
            println!(
                "{:<35} {:<10} {:<10} {:<10} {:<10}",
                "----------------", "-----", "---------", "-----", "-------"
            );

            let show_group_headings = configs.iter().any(|config_file| !detect_group_path(config_file).is_empty());
            let mut displayed_group: Option<String> = None;
            for config_file in configs {
                let comp = detect_component(&config_file);
                let mut config = Config::new();
                config.apply_component_defaults(&comp);

                let config_loaded = config.load(&config_file).is_ok();
                let config_finalized = if config_loaded { config.finalize().is_ok() } else { false };

                let config_name = if config_loaded {
                    config.configname.clone()
                } else {
                    std::path::Path::new(&config_file)
                        .file_stem()
                        .map(|s| s.to_string_lossy().to_string())
                };
                let group_path = if config.group_path.is_empty() {
                    detect_group_path(&config_file)
                } else {
                    config.group_path.clone()
                };
                if show_group_headings && displayed_group.as_deref() != Some(group_path.as_str()) {
                    let group_label = if group_path.is_empty() {
                        "default"
                    } else {
                        group_path.as_str()
                    };
                    println!();
                    println!("Grouping: {}", group_label);
                    println!("------------------------------");
                    displayed_group = Some(group_path.clone());
                }

                let mut running_count = 0;
                let mut crashed_count = 0;
                let expected_count = if config_loaded { config.instances } else { 1 };

                let mut state_dir = paths::get_config_state_dir(
                    config.host_dir.as_deref(),
                    &group_path,
                    &comp,
                    config_name.as_deref().unwrap_or("unknown"),
                );

                if !config_loaded && !state_dir.exists() {
                    if let Ok(h) = hostname::get() {
                        let h_str = h.to_string_lossy().to_string();
                        let guessed_dir = paths::get_config_state_dir(
                            Some(&h_str),
                            &group_path,
                            &comp,
                            config_name.as_deref().unwrap_or("unknown"),
                        );
                        if guessed_dir.exists() {
                            state_dir = guessed_dir;
                            config.host_dir = Some(h_str);
                        }
                    }
                }

                let instances_requested_file = state_dir.join("instances_expected");

                let instances_requested = if instances_requested_file.exists() {
                    std::fs::read_to_string(instances_requested_file)
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0)
                } else {
                    0
                };

                for i in 1..=100 {
                    if let Some(pid_file) = paths::find_grouped_pid_filename(
                        config.host_dir.as_deref(),
                        &group_path,
                        &comp,
                        config_name.as_deref(),
                        i,
                    ) {
                        if let Ok(pid_str) = std::fs::read_to_string(&pid_file) {
                            if let Ok(pid) = pid_str.trim().parse::<i32>() {
                                if is_process_running(pid) {
                                    running_count += 1;
                                } else {
                                    crashed_count += 1;
                                }
                            }
                        }
                    } else if i > 10 && i > expected_count {
                        break;
                    }
                }

                let state_exists = if state_dir.exists() {
                    std::fs::read_dir(&state_dir)
                        .map(|mut entries| entries.next().is_some())
                        .unwrap_or(false)
                } else {
                    false
                };

                let is_interactive = (comp == "post" || comp == "cpost") && config.sleep.is_zero();

                let mut state = if state_dir.join("disabled").exists() {
                    "stop".to_string()
                } else if crashed_count > 0 && running_count == 0 {
                    "crashed".to_string()
                } else if instances_requested == 0 && running_count == 0 {
                    if is_interactive {
                        "inte".to_string()
                    } else if state_exists {
                        "stop".to_string()
                    } else {
                        "new".to_string()
                    }
                } else if running_count == 0 {
                    if is_interactive {
                        "inte".to_string()
                    } else {
                        "stop".to_string()
                    }
                } else if running_count < instances_requested {
                    "part".to_string()
                } else {
                    "run".to_string()
                };

                if running_count > 0 && !config.vip.is_empty() && !config.has_vip() {
                    state = "wVip".to_string();
                }

                if !config_loaded || !config_finalized {
                    state = format!("{} (ERR)", state);
                }

                // Try to read metrics
                let mut msg_rate = "-".to_string();
                let mut last_hk = "-".to_string();

                if let Some(ref c_name) = config_name {
                    for i in 1..=100 {
                        if let Some(metrics_file) =
                            paths::find_grouped_metrics_filename(config.host_dir.as_deref(), &group_path, &comp, Some(c_name), i)
                        {
                            if let Ok(content) = std::fs::read_to_string(metrics_file) {
                                if let Ok(metrics) = serde_json::from_str::<serde_json::Value>(&content) {
                                    if let Some(flow) = metrics.get("flow") {
                                        if let (Some(msg_out), Some(start_time_str)) =
                                            (flow.get("msg_count_out"), flow.get("start_time"))
                                        {
                                            let msg_count = msg_out.as_u64().unwrap_or(0);
                                            if let Ok(start_time) =
                                                chrono::DateTime::parse_from_rfc3339(start_time_str.as_str().unwrap_or(""))
                                            {
                                                let duration = chrono::Utc::now().signed_duration_since(start_time);
                                                let secs = duration.num_seconds().max(1);
                                                msg_rate = format!("{:.2}", msg_count as f64 / secs as f64);
                                            }
                                        }
                                        if let Some(last_hk_str) = flow.get("last_housekeeping") {
                                            if let Ok(last_hk_dt) =
                                                chrono::DateTime::parse_from_rfc3339(last_hk_str.as_str().unwrap_or(""))
                                            {
                                                let duration = chrono::Utc::now().signed_duration_since(last_hk_dt);
                                                let secs = duration.num_seconds();
                                                if secs < 60 {
                                                    last_hk = format!("{}s", secs);
                                                } else if secs < 3600 {
                                                    last_hk = format!("{}m", secs / 60);
                                                } else {
                                                    last_hk = format!("{}h", secs / 3600);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            break;
                        } else if i > expected_count && i > 10 {
                            break;
                        }
                    }
                }

                let name = format!("{}/{}", comp, config_name.as_deref().unwrap_or("unknown"));
                println!(
                    "{:<35} {:<10} {:<10} {:<10} {:<10}",
                    name,
                    state,
                    format!("{}/{}", running_count, expected_count),
                    msg_rate,
                    last_hk
                );
            }

            let strays = sr4p::utils::find_stray_processes();
            if !strays.is_empty() {
                println!();
                println!("Stray Processes (running without pidfile):");
                println!("{:<8} {:<30} {}", "PID", "Component/Config", "Command");
                println!("{:<8} {:<30} {}", "---", "----------------", "-------");
                for s in strays {
                    let target = match (&s.component, &s.config_file) {
                        (Some(c), Some(f)) => config_display_name(s.group_path.as_deref().unwrap_or(""), c, f),
                        (Some(c), None) => c.clone(),
                        _ => "unknown".to_string(),
                    };
                    println!("{:<8} {:<30} {}", s.pid, target, s.cmdline);
                }
            }

            println!();
        }
        Commands::Enable { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");

            for config_file in configs {
                let comp = detect_component(&config_file);
                let mut config = Config::new();
                config.apply_component_defaults(&comp);
                if let Err(e) = config.load(&config_file) {
                    log::error!("Failed to load {}: {}", config_file, e);
                    continue;
                }
                if let Err(e) = config.finalize() {
                    log::error!("Failed to finalize {}: {}", config_file, e);
                    continue;
                }

                let config_name = config.configname.as_deref().unwrap_or("unknown");
                let state_dir = paths::get_config_state_dir(config.host_dir.as_deref(), &config.group_path, &comp, config_name);
                let disabled_file = state_dir.join("disabled");

                if disabled_file.exists() {
                    std::fs::remove_file(disabled_file)?;
                    println!("Enabled {}.", config_display_name(&config.group_path, &comp, config_name));
                } else {
                    println!(
                        "{} is already enabled.",
                        config_display_name(&config.group_path, &comp, config_name)
                    );
                }
            }
        }
        Commands::Disable { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");

            for config_file in configs {
                let comp = detect_component(&config_file);
                let mut config = Config::new();
                config.apply_component_defaults(&comp);
                if let Err(e) = config.load(&config_file) {
                    log::error!("Failed to load {}: {}", config_file, e);
                    continue;
                }
                if let Err(e) = config.finalize() {
                    log::error!("Failed to finalize {}: {}", config_file, e);
                    continue;
                }

                let config_name = config.configname.as_deref().unwrap_or("unknown");
                let state_dir = paths::get_config_state_dir(config.host_dir.as_deref(), &config.group_path, &comp, config_name);
                let disabled_file = state_dir.join("disabled");

                if disabled_file.exists() {
                    println!(
                        "{} is already disabled.",
                        config_display_name(&config.group_path, &comp, config_name)
                    );
                    continue;
                }

                // Check if any instances are running
                let mut running = false;
                for i in 1..=config.instances {
                    if let Some(pid_file) = paths::find_grouped_pid_filename(
                        config.host_dir.as_deref(),
                        &config.group_path,
                        &comp,
                        Some(config_name),
                        i,
                    ) {
                        if let Ok(pid_str) = std::fs::read_to_string(&pid_file) {
                            if let Ok(pid) = pid_str.trim().parse::<i32>() {
                                if is_process_running(pid) {
                                    running = true;
                                    break;
                                }
                            }
                        }
                    }
                }

                if running {
                    log::error!(
                        "Cannot disable {} while it is running!",
                        config_display_name(&config.group_path, &comp, config_name)
                    );
                    continue;
                }

                std::fs::create_dir_all(&state_dir)?;
                std::fs::File::create(disabled_file)?;
                println!("Disabled {}.", config_display_name(&config.group_path, &comp, config_name));
            }
        }
        Commands::Cleanup {
            config_patterns,
            danger_will_robinson,
        } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");

            if configs.len() > 1 && danger_will_robinson != configs.len() {
                log::error!(
                    "specify --dangerWillRobinson={} to cleanup multiple configs when > 1 involved. (actual: {}, given: {})",
                    configs.len(),
                    configs.len(),
                    danger_will_robinson
                );
                return Ok(());
            }

            for config_file in configs {
                cleanup_config(&config_file).await;
            }
        }
        Commands::Edit { config_patterns } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");

            if configs.is_empty() {
                println!("No configuration files found to edit.");
                return Ok(());
            }

            let editor = std::env::var("EDITOR").unwrap_or_else(|_| {
                if cfg!(target_os = "windows") {
                    "notepad".to_string()
                } else {
                    "vi".to_string()
                }
            });

            for config_file in configs {
                println!("Editing {} with {}...", config_file, editor);
                let status = Command::new(&editor).arg(&config_file).status()?;

                if !status.success() {
                    log::error!("Editor exited with non-zero status for {}.", config_file);
                }
            }
        }
        Commands::Declare { config_patterns } => {
            setup_logging(log_level, None)?;
            tokio::select! {
                biased;
                signal = tokio::signal::ctrl_c() => {
                    signal?;
                    sr4p::warn!("Declaration interrupted by Ctrl-C.");
                    anyhow::bail!("Declaration interrupted by Ctrl-C.");
                },
                result = declare_until_success(config_patterns, cli.users) => result?,
            }
        }
        Commands::View => {
            // Find the sr4p_ui binary. It should be in the same directory as the current executable.
            let current_exe = std::env::current_exe()?;
            let ui_exe = current_exe.with_file_name("sr4p_ui");

            if !ui_exe.exists() {
                anyhow::bail!(
                    "sr4p_ui binary not found at {}. Please build it with 'cargo build --bin sr4p_ui'",
                    ui_exe.display()
                );
            }

            sr4p::info!("Starting UI: {}", ui_exe.display());
            let mut cmd = Command::new(ui_exe);
            if let Some(ref cd) = cli.config_dir {
                cmd.arg("--configDir").arg(cd);
            }
            cmd.spawn()?.wait()?;
        }
        Commands::WebUi { port } => {
            setup_logging(log_level, None)?;
            sr4p::info!("Starting Web UI server on port {}", port);
            sr4p::info!("Open http://localhost:{} in your browser", port);

            // Serve the 'dist' directory for static files (Wasm, HTML, JS)
            let serve_dir =
                tower_http::services::ServeDir::new("dist").fallback(tower_http::services::ServeFile::new("dist/index.html"));

            let app = Router::new()
                .route("/api/configs", get(list_configs))
                .route("/api/read", get(read_file))
                .route("/api/write", post(write_file))
                .route("/api/positions", get(get_positions).post(post_positions))
                .route("/api/action", post(handle_action))
                .fallback_service(serve_dir)
                .layer(CorsLayer::permissive());

            let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
            axum::serve(listener, app).await?;
        }
        Commands::Post { config_patterns, files } => {
            setup_logging(log_level, None)?;

            log::warn!("config: {:?}  files: {:?} ", config_patterns, files);

            let comp = "post".to_string();
            // An empty pattern list means "every config" to resolve_patterns,
            // which is right for start/stop/status and wrong for post.
            if config_patterns.is_empty() {
                anyhow::bail!("no posting configuration specified");
            }
            let configs = resolve_patterns(config_patterns, &comp);

            // Python's `sr3_post` goes through `sarracenia.config.one_config`,
            // which parses exactly one configuration and builds one flow; the
            // paths to announce arrive as `post_paths` for that flow to loop
            // over.  Multiple configs are a usage error, as in `foreground`.
            if configs.len() > 1 {
                anyhow::bail!("Post only supports one configuration at a time. Found: {:?}", configs);
            }
            if configs.is_empty() {
                anyhow::bail!("No configuration found matching pattern.");
            }

            for config_file in configs {
                log::warn!("in the config loop, config_file: {:?}", config_file);
                let mut config_obj = Config::new();
                config_obj.apply_component_defaults(&comp);
                config_obj.load(&config_file)?;
                config_obj.finalize()?;

                // Pass the files from CLI to the gather plugin via config
                config_obj.post_paths = files.iter().map(PathBuf::from).collect();

                let retry_empty_before_exit = config_obj.retry_empty_before_exit;
                let housekeeping_interval = config_obj.housekeeping;

                let mut flow = SubscribeFlow::new(config_obj)?;
                let mut total_announced = 0;
                let mut total_found = 0;

                flow.connect().await?;
                for cb_mutex in flow.callbacks() {
                    let mut cb = cb_mutex.lock().await;
                    cb.on_start().await?;
                }

                let mut last_housekeeping = std::time::Instant::now();
                let mut final_attempt_done = false;
                loop {
                    let mut worklist = Worklist::new();
                    let cycle = flow.run_once(&mut worklist).await;

                    if last_housekeeping.elapsed() >= housekeeping_interval {
                        let _ = flow.housekeeping().await;
                        last_housekeeping = std::time::Instant::now();
                    }

                    let batch_count = cycle?;
                    total_found += batch_count;
                    if batch_count == 0 {
                        let mut has_gather_work = false;
                        let mut has_retries = false;
                        for cb_mutex in flow.callbacks() {
                            let cb = cb_mutex.lock().await;
                            if cb.has_pending_retries() {
                                if cb.name() == "retry" {
                                    has_retries = true;
                                } else {
                                    has_gather_work = true;
                                }
                            }
                        }

                        if has_gather_work {
                            sr4p::info!("pending files waiting: looping...");
                            let _ = flow.housekeeping().await;
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                            continue;
                        }
                        if has_retries && retry_empty_before_exit {
                            sr4p::info!("retryEmptyBeforeExit=true: retrying messages left in retry queues...");
                            let _ = flow.housekeeping().await;
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                            continue;
                        }
                        if has_retries {
                            if !final_attempt_done {
                                final_attempt_done = true;
                                sr4p::info!("rotating pending retries into the active queue for a final attempt...");
                                let _ = flow.housekeeping().await;
                                continue;
                            }
                            sr4p::info!("retry queues still hold messages; leaving them for the next run.");
                            let _ = flow.housekeeping().await;
                        }
                        break;
                    } else {
                        let mut has_gather_work = false;
                        let mut has_retries = false;
                        for cb_mutex in flow.callbacks() {
                            let cb = cb_mutex.lock().await;
                            if cb.has_pending_retries() {
                                if cb.name() == "retry" {
                                    has_retries = true;
                                } else {
                                    has_gather_work = true;
                                }
                            }
                        }
                        if !has_gather_work && has_retries {
                            sr4p::info!("pending retries waiting: rotating queues...");
                            let _ = flow.housekeeping().await;
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        }
                    }
                    total_announced += batch_count;
                }
                for cb_mutex in flow.callbacks() {
                    let mut cb = cb_mutex.lock().await;
                    let _ = cb.on_stop().await;
                }
                flow.shutdown().await?;
                sr4p::info!(
                    "Successfully announced {} files (out of {} found) using {}.",
                    total_announced,
                    total_found,
                    config_file
                );
            }
        }
        Commands::Remove {
            config_patterns,
            danger_will_robinson,
        } => {
            setup_logging(log_level, None)?;
            let configs = resolve_patterns(config_patterns, "subscribe");

            if configs.len() > 1 && danger_will_robinson != configs.len() {
                log::error!(
                    "specify --dangerWillRobinson={} to remove multiple configs when > 1 involved. (actual: {}, given: {})",
                    configs.len(),
                    configs.len(),
                    danger_will_robinson
                );
                return Ok(());
            }

            for config_file in configs {
                sr4p::info!("Cleaning up and removing configuration: {}", config_file);
                let state_dir = cleanup_config(&config_file).await;

                if std::path::Path::new(&config_file).exists() {
                    if let Err(e) = std::fs::remove_file(&config_file) {
                        log::error!("Failed to remove configuration file {}: {}", config_file, e);
                    } else {
                        sr4p::info!("Removed configuration file {}", config_file);
                    }
                }

                if let Some(state_dir) = state_dir {
                    if state_dir.exists() {
                        if let Err(e) = std::fs::remove_dir_all(&state_dir) {
                            log::error!("Failed to remove state directory {}: {}", state_dir.display(), e);
                        } else {
                            sr4p::info!("Removed state directory {}", state_dir.display());
                        }
                    }
                }
            }
        }
        Commands::RunInstance {
            component,
            config_file,
            instance,
        } => {
            let mut config = Config::new();
            config.apply_component_defaults(&component);
            config.load(&config_file)?;
            config.finalize()?;
            // Per-instance retry queues are named after the instance number,
            // matching Python's `post_retry_%03d`.
            config.instance = Some(instance);

            let state_dir = paths::get_config_state_dir(
                config.host_dir.as_deref(),
                &config.group_path,
                &component,
                config.configname.as_deref().unwrap_or("unknown"),
            );
            if state_dir.join("disabled").exists() {
                anyhow::bail!("Config {} is disabled. Instance {} cannot start.", config_file, instance);
            }

            let log_file = paths::get_grouped_log_filename(
                config.host_dir.as_deref(),
                &config.group_path,
                &component,
                config.configname.as_deref(),
                instance,
            );
            let pid_file = paths::get_grouped_pid_filename(
                config.host_dir.as_deref(),
                &config.group_path,
                &component,
                config.configname.as_deref(),
                instance,
            );

            sr4p::utils::setup_logging_with_perm(log_level, Some(log_file.clone()), config.perm_log)?;
            sr4p::info!(
                "Instance {} starting. Log: {}, PID: {}",
                instance,
                log_file.display(),
                std::process::id()
            );

            if let Some(parent) = pid_file.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut f = std::fs::File::create(&pid_file)?;
            write!(f, "{}", std::process::id())?;

            let token = tokio_util::sync::CancellationToken::new();
            let token_clone = token.clone();

            let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = sigterm.recv() => {},
                }
                sr4p::info!("Shutdown signal received, shutting down instance {}...", instance);
                token_clone.cancel();
            });

            let res = match component.as_str() {
                "sender" => {
                    let mut flow = SenderFlow::new(config).map_err(log_unbuildable_flow)?;
                    flow.connect_full(true, true).await?;
                    flow.run_with_shutdown(token).await
                }
                "subscribe" | "shovel" | "post" | "sarra" | "report" | "poll" | "watch" | "winnow" | "cpost" | "cpump" => {
                    let mut flow = SubscribeFlow::new(config).map_err(log_unbuildable_flow)?;
                    flow.connect().await?;
                    flow.run_with_shutdown(token).await
                }
                _ => anyhow::bail!("Unsupported component: {}", component),
            };

            let _ = std::fs::remove_file(pid_file);
            if let Err(ref e) = res {
                sr4p::error!("Instance {} of {} failed: {:?}", instance, config_file, e);
            }
            res?;
        }
        Commands::Convert { configs } => {
            setup_logging(log_level, None)?;
            sr4p::config::convert::convert_all(&configs, wololo, danger_will_robinson)?;
        }
        Commands::Sanity {} => {
            log::warn!("Sanity not implemented");
        }
    }

    Ok(())
}

#[derive(serde::Deserialize)]
struct FilePath {
    path: String,
}

async fn list_configs() -> Json<Vec<ConfigInfo>> {
    let backend = NativeBackend;
    Json(backend.load_configs().await)
}

async fn read_file(Query(params): Query<FilePath>) -> Result<String, (axum::http::StatusCode, String)> {
    let backend = NativeBackend;
    backend
        .read_file(&params.path)
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e))
}

async fn write_file(Query(params): Query<FilePath>, body: String) -> Result<(), (axum::http::StatusCode, String)> {
    let backend = NativeBackend;
    backend
        .write_file(&params.path, &body)
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e))
}

async fn get_positions() -> Json<std::collections::HashMap<String, (f32, f32)>> {
    let backend = NativeBackend;
    Json(backend.load_positions().await)
}

async fn post_positions(
    axum::extract::Json(positions): axum::extract::Json<std::collections::HashMap<String, (f32, f32)>>,
) -> Result<(), (axum::http::StatusCode, String)> {
    let backend = NativeBackend;
    backend
        .save_positions(positions)
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e))
}

#[derive(serde::Deserialize)]
struct ActionPayload {
    action: String,
    target: String,
}

async fn handle_action(
    axum::extract::Json(payload): axum::extract::Json<ActionPayload>,
) -> Result<String, (axum::http::StatusCode, String)> {
    let backend = NativeBackend;
    match backend.execute_action(&payload.action, &payload.target).await {
        Ok(output) => Ok(output),
        Err(e) => Err((axum::http::StatusCode::INTERNAL_SERVER_ERROR, e)),
    }
}
