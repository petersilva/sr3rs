//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::flowcb::FlowCB;
use crate::flow::Worklist;
use crate::message::Message;
use crate::transfer::sftp::SftpTransfer;
use crate::Config;
use crate::utils::redact_url;
use async_trait::async_trait;
use std::path::{Path, PathBuf};

use crate::flow::flowcb::scheduled::Scheduler;

pub struct PollPlugin {
    pub name: String,
    pub config: Config,
    pub scheduler: Scheduler,
}

impl PollPlugin {
    pub fn new(config: &Config) -> Self {
        Self {
            name: "poll".to_string(),
            config: config.clone(),
            scheduler: Scheduler::new(config, std::time::Duration::from_secs(10)), // Default 10s polling interval
        }
    }

    fn remote_paths_to_poll(config: &Config, poll_url_path: &str) -> Vec<PathBuf> {
        if !config.path.is_empty() {
            return config.path.clone();
        }

        if !poll_url_path.is_empty() && poll_url_path != "/" {
            return vec![PathBuf::from(poll_url_path)];
        }

        // `directory` is the local output destination, not a remote input
        // root. In particular, never turn an empty path list and `pollUrl /`
        // into a recursive scan of the SFTP account's home directory.
        Vec::new()
    }

    async fn poll_directory_sftp(
        &self,
        sftp: &SftpTransfer,
        base_url: &str,
        remote_path: &Path,
        worklist: &mut Worklist,
    ) -> anyhow::Result<()> {
        let entries = match sftp.readdir(base_url, remote_path).await {
            Ok(e) => e,
            Err(e) => {
                crate::warn!("POLL SFTP: Could not list directory {}: {}", remote_path.display(), e);
                return Ok(());
            }
        };

        for (entry_path, stat) in entries {
            let file_name = match entry_path.file_name().and_then(|n| n.to_str()) {
                Some(name) => name,
                None => continue,
            };

            if file_name == "." || file_name == ".." {
                continue;
            }

            let rel_path = entry_path.strip_prefix("/").unwrap_or(&entry_path).to_string_lossy().to_string();
            let mut msg = Message::new(base_url, &rel_path);

            if stat.is_dir() {
                msg.file_operation.insert("directory".to_string(), "".to_string());
                if let Some(mtime) = stat.mtime {
                    let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(mtime as i64, 0);
                    if let Some(dt) = dt {
                        msg.fields.insert("mtime".to_string(), dt.to_rfc3339());
                    }
                }
                worklist.incoming.push(msg);

                if self.config.recursive {
                    Box::pin(self.poll_directory_sftp(sftp, base_url, &entry_path, worklist)).await?;
                }
            } else if stat.file_type() == ssh2::FileType::Symlink
                && !self.config.follow_symlinks
            {
                match sftp.readlink(base_url, &entry_path).await {
                    Ok(target) => {
                        msg.file_operation.insert(
                            "link".to_string(),
                            target.to_string_lossy().to_string(),
                        );
                        if let Some(mtime) = stat.mtime {
                            let dt =
                                chrono::DateTime::<chrono::Utc>::from_timestamp(mtime as i64, 0);
                            if let Some(dt) = dt {
                                msg.fields.insert("mtime".to_string(), dt.to_rfc3339());
                            }
                        }
                        worklist.incoming.push(msg);
                    }
                    Err(e) => {
                        crate::warn!(
                            "POLL SFTP: Could not read symlink target for {}: {}",
                            entry_path.display(),
                            e
                        );
                    }
                }
            } else {
                if let Some(size) = stat.size {
                    msg.fields.insert("size".to_string(), size.to_string());
                }
                if let Some(mtime) = stat.mtime {
                    let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(mtime as i64, 0);
                    if let Some(dt) = dt {
                        msg.fields.insert("mtime".to_string(), dt.to_rfc3339());
                    }
                }
                msg.identity.insert("method".to_string(), "cod".to_string());
                worklist.incoming.push(msg);
            }
        }

        Ok(())
    }
}

#[async_trait]
impl FlowCB for PollPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    async fn gather(&mut self, worklist: &mut Worklist) -> anyhow::Result<()> {
        if !self.config.is_active() {
            crate::debug!("POLL: component is passive (no VIP), skipping remote polling.");
            return Ok(());
        }

        if !self.scheduler.ready_to_gather() {
            return Ok(());
        }

        let poll_url_str = match &self.config.poll_url {
            Some(u) => u.clone(),
            None => {
                crate::warn!("POLL: No pollUrl configured.");
                return Ok(());
            }
        };

        let parsed_url = match url::Url::parse(&poll_url_str) {
            Ok(u) => u,
            Err(e) => {
                crate::error!("POLL: Failed to parse poll_url {}: {}", redact_url(&poll_url_str), e);
                return Ok(());
            }
        };

        match parsed_url.scheme() {
            "sftp" => {
                crate::info!("POLL SFTP: Polling {}", redact_url(&poll_url_str));
                let sftp = SftpTransfer::new(&self.config);
                
                let base_url = if let Some(host) = parsed_url.host_str() {
                    let user_part = if !parsed_url.username().is_empty() {
                        format!("{}@", parsed_url.username())
                    } else {
                        String::new()
                    };
                    let port_part = if let Some(port) = parsed_url.port() {
                        format!(":{}", port)
                    } else {
                        String::new()
                    };
                    format!("sftp://{}{}{}/", user_part, host, port_part)
                } else {
                    "sftp://localhost/".to_string()
                };

                let remote_paths = Self::remote_paths_to_poll(&self.config, parsed_url.path());
                if remote_paths.is_empty() {
                    crate::warn!(
                        "POLL SFTP: no remote paths configured for {} (set `path`; `directory` is the local output)",
                        redact_url(&poll_url_str)
                    );
                }
                for remote_path in remote_paths {
                    self.poll_directory_sftp(&sftp, &base_url, &remote_path, worklist).await?;
                }
            }
            scheme => {
                crate::warn!("POLL: Polling scheme '{}' for {} is not natively implemented yet.", scheme, redact_url(&poll_url_str));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_poll_plugin_new() {
        let config = Config::default();
        let plugin = PollPlugin::new(&config);
        assert_eq!(plugin.name, "poll");
    }

    #[test]
    fn test_poll_uses_configured_remote_paths_not_output_directory() {
        let mut config = Config::default();
        config.directory = PathBuf::from("/tmp/local-output");
        config.path = vec![
            PathBuf::from("/remote/one"),
            PathBuf::from("/remote/two"),
        ];

        assert_eq!(
            PollPlugin::remote_paths_to_poll(&config, "/"),
            vec![
                PathBuf::from("/remote/one"),
                PathBuf::from("/remote/two"),
            ]
        );

        config.path.clear();
        assert!(
            PollPlugin::remote_paths_to_poll(&config, "/").is_empty(),
            "an SFTP root URL must not fall back to the local output directory or remote home"
        );
        assert_eq!(
            PollPlugin::remote_paths_to_poll(&config, "/remote/base"),
            vec![PathBuf::from("/remote/base")]
        );
    }

    #[test]
    fn test_poll_plugin_scheduler_pacing() {
        let mut config = Config::default();
        config.scheduled_interval = std::time::Duration::from_secs(10);

        let mut plugin = PollPlugin::new(&config);
        // First check ready immediately on startup
        assert!(plugin.scheduler.ready_to_gather());

        // Second check immediately after should be false due to 10s interval pacing
        assert!(!plugin.scheduler.ready_to_gather());
    }
}
