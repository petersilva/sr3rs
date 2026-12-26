//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use directories::ProjectDirs;
use lazy_static::lazy_static;
use std::path::PathBuf;
use std::sync::Mutex;

lazy_static! {
    static ref CONFIG_DIR_OVERRIDE: Mutex<Option<PathBuf>> = Mutex::new(None);
}

pub fn set_config_dir_override(path: PathBuf) {
    let mut expanded_path = path;
    if let Some(path_str) = expanded_path.to_str() {
        if path_str.starts_with("~/") {
            let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
            expanded_path = PathBuf::from(home).join(&path_str[2..]);
        }
    }

    if let Ok(mut guard) = CONFIG_DIR_OVERRIDE.lock() {
        *guard = Some(expanded_path);
    }
}

pub fn get_config_dir_override() -> Option<PathBuf> {
    CONFIG_DIR_OVERRIDE.lock().ok()?.clone()
}

pub fn is_config_dir_overridden() -> bool {
    CONFIG_DIR_OVERRIDE.lock().map(|g| g.is_some()).unwrap_or(false)
}

pub fn get_user_cache_dir(host_dir: Option<&str>) -> PathBuf {
    if is_config_dir_overridden() {
        // Return a path that is unlikely to exist and should not be used for state
        return PathBuf::from("/tmp/sr4p_no_state_cache");
    }

    let mut base = ProjectDirs::from("ca.gc.science", "sarracenia", "sr4p")
        .map(|d| d.cache_dir().to_path_buf())
        .unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
            PathBuf::from(home).join(".cache").join("sr4p")
        });

    if let Some(h) = host_dir {
        base = base.join(h);
    }
    base
}

/// Return a flow's cache directory. The empty group retains the legacy
/// `<cache>/<component>/<config>` location.
pub fn get_config_state_dir(host_dir: Option<&str>, group_path: &str, component: &str, configuration: &str) -> PathBuf {
    let mut state_dir = get_user_cache_dir(host_dir);
    for part in std::path::Path::new(group_path).components() {
        if let std::path::Component::Normal(part) = part {
            state_dir.push(part);
        }
    }
    state_dir.join(component).join(configuration)
}

pub fn get_user_config_dir() -> PathBuf {
    if let Some(overridden) = get_config_dir_override() {
        return overridden;
    }

    get_local_user_config_dir()
}

/// Return the local per-user config directory, ignoring `--configDir`.
/// UI state such as node positions belongs to the local client even when it
/// is viewing a remote configuration tree.
pub fn get_local_user_config_dir() -> PathBuf {
    ProjectDirs::from("ca.gc.science", "sarracenia", "sr4p")
        .map(|d| d.config_dir().to_path_buf())
        .unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
            PathBuf::from(home).join(".config").join("sr4p")
        })
}

pub fn get_log_dir(host_dir: Option<&str>) -> PathBuf {
    get_user_cache_dir(host_dir).join("log")
}

pub fn get_log_filename(host_dir: Option<&str>, component: &str, configuration: Option<&str>, instance: u32) -> PathBuf {
    get_grouped_log_filename(host_dir, "", component, configuration, instance)
}

pub fn get_grouped_log_filename(
    host_dir: Option<&str>,
    group_path: &str,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> PathBuf {
    let config_part = configuration
        .map(|c| format!("_{}", c.trim_end_matches(".conf")))
        .unwrap_or_default();

    let mut log_dir = get_log_dir(host_dir);
    for part in std::path::Path::new(group_path).components() {
        if let std::path::Component::Normal(part) = part {
            log_dir.push(part);
        }
    }
    log_dir.join(format!("{}{}_{:02}.log", component, config_part, instance))
}

pub fn get_pid_filename(host_dir: Option<&str>, component: &str, configuration: Option<&str>, instance: u32) -> PathBuf {
    get_grouped_pid_filename(host_dir, "", component, configuration, instance)
}

pub fn get_grouped_pid_filename(
    host_dir: Option<&str>,
    group_path: &str,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> PathBuf {
    let config_part = configuration.map(|c| c.trim_end_matches(".conf")).unwrap_or("unknown");

    get_config_state_dir(host_dir, group_path, component, config_part)
        .join(format!("{}_{}_{:02}.pid", component, config_part, instance))
}

pub fn find_pid_filename(
    host_dir: Option<&str>,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> Option<PathBuf> {
    find_grouped_pid_filename(host_dir, "", component, configuration, instance)
}

pub fn find_grouped_pid_filename(
    host_dir: Option<&str>,
    group_path: &str,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> Option<PathBuf> {
    let p1 = get_grouped_pid_filename(host_dir, group_path, component, configuration, instance);
    if p1.exists() {
        return Some(p1);
    }

    if host_dir.is_none() {
        if let Ok(h) = hostname::get() {
            let h_str = h.to_string_lossy();
            let p2 = get_grouped_pid_filename(Some(&h_str), group_path, component, configuration, instance);
            if p2.exists() {
                return Some(p2);
            }
        }
    } else {
        let p3 = get_grouped_pid_filename(None, group_path, component, configuration, instance);
        if p3.exists() {
            return Some(p3);
        }
    }

    None
}

pub fn get_metrics_dir(host_dir: Option<&str>) -> PathBuf {
    get_user_cache_dir(host_dir).join("metrics")
}

pub fn get_metrics_filename(host_dir: Option<&str>, component: &str, configuration: Option<&str>, instance: u32) -> PathBuf {
    get_grouped_metrics_filename(host_dir, "", component, configuration, instance)
}

pub fn get_grouped_metrics_filename(
    host_dir: Option<&str>,
    group_path: &str,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> PathBuf {
    let config_part = configuration
        .map(|c| format!("_{}", c.trim_end_matches(".conf")))
        .unwrap_or_default();

    let mut metrics_dir = get_metrics_dir(host_dir);
    for part in std::path::Path::new(group_path).components() {
        if let std::path::Component::Normal(part) = part {
            metrics_dir.push(part);
        }
    }
    metrics_dir.join(format!("{}{}_{:02}.json", component, config_part, instance))
}

pub fn find_metrics_filename(
    host_dir: Option<&str>,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> Option<PathBuf> {
    find_grouped_metrics_filename(host_dir, "", component, configuration, instance)
}

pub fn find_grouped_metrics_filename(
    host_dir: Option<&str>,
    group_path: &str,
    component: &str,
    configuration: Option<&str>,
    instance: u32,
) -> Option<PathBuf> {
    let m1 = get_grouped_metrics_filename(host_dir, group_path, component, configuration, instance);
    if m1.exists() {
        return Some(m1);
    }

    if host_dir.is_none() {
        if let Ok(h) = hostname::get() {
            let h_str = h.to_string_lossy();
            let m2 = get_grouped_metrics_filename(Some(&h_str), group_path, component, configuration, instance);
            if m2.exists() {
                return Some(m2);
            }
        }
    } else {
        let m3 = get_grouped_metrics_filename(None, group_path, component, configuration, instance);
        if m3.exists() {
            return Some(m3);
        }
    }

    None
}
