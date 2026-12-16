//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::flowcb::FlowCB;
use crate::message::Message;
use crate::Config;
use async_trait::async_trait;
use std::path::Path;

pub struct SmcDownloadCpPlugin {
    config: Config,
}

impl SmcDownloadCpPlugin {
    pub fn new(config: &Config) -> Self {
        Self { config: config.clone() }
    }
}

#[async_trait]
impl FlowCB for SmcDownloadCpPlugin {
    fn name(&self) -> &str {
        "smc_download_cp"
    }

    async fn download(&self, m: &Message, local_file: &Path) -> anyhow::Result<Option<u64>> {
        let cmd_template = self
            .config
            .options
            .get("download_cp_command")
            .or_else(|| self.config.options.get("accelCpCommand"))
            .or_else(|| self.config.options.get("accel_cp_command"))
            .cloned()
            .unwrap_or_else(|| "cp --preserve=timestamps".to_string());

        let source_path = crate::transfer::file::resolve_local_source_path(m);

        if let Some(parent) = local_file.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let arg1 = source_path.to_string_lossy().to_string();
        let arg2 = local_file.to_string_lossy().to_string();

        let cmd_str = if cmd_template.contains("%s") && cmd_template.contains("%d") {
            cmd_template.replace("%s", &arg1).replace("%d", &arg2)
        } else {
            format!("{} {} {}", cmd_template, arg1, arg2)
        };

        let parts: Vec<&str> = cmd_str.split_whitespace().collect();
        if parts.is_empty() {
            return Ok(None);
        }

        crate::info!("SmcDownloadCpPlugin executing: {}", cmd_str);
        let status = std::process::Command::new(parts[0])
            .args(&parts[1..])
            .status()
            .map_err(|e| anyhow::anyhow!("Failed to execute download_cp command '{}': {}", cmd_str, e))?;

        if status.success() {
            let metadata = std::fs::metadata(local_file)?;
            Ok(Some(metadata.len()))
        } else {
            Err(anyhow::anyhow!(
                "download_cp command failed with exit status {:?}: {}",
                status.code(),
                cmd_str
            ))
        }
    }
}
