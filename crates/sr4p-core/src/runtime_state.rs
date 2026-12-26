use crate::config::{paths, Config};

pub fn is_process_running(pid: i32) -> bool {
    pid > 0 && unsafe { libc::kill(pid, 0) == 0 }
}

/// Determine the displayed lifecycle state for a configuration.
pub fn get_state(config_file: &str) -> String {
    let component = crate::config::detect_component(config_file);
    let mut config = Config::new();
    config.apply_component_defaults(&component);

    let config_loaded = config.load(config_file).is_ok();
    let config_finalized = config_loaded && config.finalize().is_ok();
    let config_name = if config_loaded {
        config.configname.clone()
    } else {
        std::path::Path::new(config_file)
            .file_stem()
            .map(|stem| stem.to_string_lossy().to_string())
    };
    let detected_group_path = crate::config::detect_group_path(config_file);
    let group_path = if config_loaded {
        config.group_path.as_str()
    } else {
        detected_group_path.as_str()
    };

    let mut running_count = 0;
    let expected_count = if config_loaded { config.instances } else { 1 };
    let mut state_dir = paths::get_config_state_dir(
        config.host_dir.as_deref(),
        group_path,
        &component,
        config_name.as_deref().unwrap_or("unknown"),
    );

    if !config_loaded && !state_dir.exists() {
        if let Ok(host) = hostname::get() {
            let host = host.to_string_lossy().to_string();
            let guessed_dir = paths::get_config_state_dir(
                Some(&host),
                group_path,
                &component,
                config_name.as_deref().unwrap_or("unknown"),
            );
            if guessed_dir.exists() {
                state_dir = guessed_dir;
                config.host_dir = Some(host);
            }
        }
    }

    let instances_requested = state_dir
        .join("instances_expected")
        .exists()
        .then(|| std::fs::read_to_string(state_dir.join("instances_expected")).ok())
        .flatten()
        .and_then(|contents| contents.parse().ok())
        .unwrap_or(0);

    for instance in 1..=100 {
        if let Some(pid_file) = paths::find_grouped_pid_filename(
            config.host_dir.as_deref(),
            group_path,
            &component,
            config_name.as_deref(),
            instance,
        ) {
            if let Ok(pid_text) = std::fs::read_to_string(pid_file) {
                if let Ok(pid) = pid_text.trim().parse::<i32>() {
                    if is_process_running(pid) {
                        running_count += 1;
                    }
                }
            }
        } else if instance > 10 && instance > expected_count {
            break;
        }
    }

    let state_exists = state_dir
        .exists()
        .then(|| {
            std::fs::read_dir(&state_dir)
                .map(|mut entries| entries.next().is_some())
                .unwrap_or(false)
        })
        .unwrap_or(false);
    let is_interactive = (component == "post" || component == "cpost") && config.sleep.is_zero();

    let mut state = if state_dir.join("disabled").exists() {
        "stop".to_string()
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
        state = format!("{state} (ERR)");
    }
    state
}
