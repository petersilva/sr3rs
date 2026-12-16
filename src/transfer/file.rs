//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::message::Message;
use crate::transfer::Transfer;
use crate::Config;
use async_trait::async_trait;
use std::fs;
use std::path::Path;
use std::process::Command;

pub fn resolve_local_source_path(msg: &Message) -> std::path::PathBuf {
    let raw_path = if let Ok(u) = url::Url::parse(&msg.base_url) {
        u.path().to_string()
    } else {
        msg.base_url.clone()
    };

    let clean_raw = raw_path.trim_end_matches('/');
    let clean_rel = msg.rel_path.trim_start_matches('/');

    if !clean_raw.is_empty() && clean_raw != "/" {
        let base_p = std::path::PathBuf::from(clean_raw);
        if clean_rel.starts_with(clean_raw.trim_start_matches('/')) {
            std::path::PathBuf::from("/").join(clean_rel)
        } else {
            base_p.join(clean_rel)
        }
    } else if clean_rel.starts_with('/') || clean_rel.starts_with("home/") {
        std::path::PathBuf::from("/").join(clean_rel)
    } else if let Ok(home) = std::env::var("HOME") {
        std::path::PathBuf::from(home).join(clean_rel)
    } else {
        std::path::PathBuf::from("/").join(clean_rel)
    }
}

pub struct FileTransfer {
    config: Config,
}

impl FileTransfer {
    pub fn new(config: &Config) -> Self {
        Self { config: config.clone() }
    }

    fn get_accelerated(&self, source_path: &Path, local_file: &Path) -> anyhow::Result<Option<u64>> {
        let cmd_template = match self
            .config
            .options
            .get("accelCpCommand")
            .or_else(|| self.config.options.get("accel_cp_command"))
            .or_else(|| self.config.options.get("download_cp_command"))
        {
            Some(tpl) => tpl.clone(),
            None => {
                if self.config.accel_threshold > 0 {
                    if let Ok(meta) = fs::metadata(source_path) {
                        if meta.len() >= self.config.accel_threshold as u64 {
                            "/bin/cp %s %d".to_string()
                        } else {
                            return Ok(None);
                        }
                    } else {
                        return Ok(None);
                    }
                } else {
                    return Ok(None);
                }
            }
        };

        let arg1 = source_path.to_string_lossy().to_string();
        let arg2 = local_file.to_string_lossy().to_string();
        let cmd_str = cmd_template.replace("%s", &arg1).replace("%d", &arg2);
        let parts: Vec<&str> = cmd_str.split_whitespace().collect();
        if parts.is_empty() {
            return Ok(None);
        }
        log::info!("accel_cp: {}", cmd_str);
        let status = Command::new(parts[0])
            .args(&parts[1..])
            .status()
            .map_err(|e| anyhow::anyhow!("Failed to execute accel_cp command '{}': {}", cmd_str, e))?;

        if status.success() {
            let metadata = fs::metadata(local_file)?;
            Ok(Some(metadata.len()))
        } else {
            Err(anyhow::anyhow!(
                "accel_cp command failed with exit status {:?}: {}",
                status.code(),
                cmd_str
            ))
        }
    }
}

#[async_trait]
impl Transfer for FileTransfer {
    async fn get(&self, msg: &Message, local_file: &Path) -> anyhow::Result<u64> {
        let source_path = resolve_local_source_path(msg);

        if !source_path.exists() {
            return Err(anyhow::anyhow!("Source file not found: {}", source_path.display()));
        }

        if let Some(parent) = local_file.parent() {
            fs::create_dir_all(parent)?;
        }

        if let Some(size) = self.get_accelerated(&source_path, local_file)? {
            return Ok(size);
        }

        fs::copy(&source_path, local_file)?;
        let metadata = fs::metadata(local_file)?;
        Ok(metadata.len())
    }

    async fn put(&self, _msg: &Message, local_file: &Path, remote_file: &str) -> anyhow::Result<u64> {
        let dst = Path::new(remote_file);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(local_file, dst)?;
        let metadata = fs::metadata(dst)?;
        Ok(metadata.len())
    }

    async fn mkdir(&self, remote_dir: &str) -> anyhow::Result<()> {
        let path = Path::new(remote_dir);
        if !path.exists() {
            fs::create_dir_all(path)?;
        }
        Ok(())
    }

    async fn remove(&self, remote_file: &str) -> anyhow::Result<()> {
        let path = Path::new(remote_file);
        if path.is_dir() {
            let _ = fs::remove_dir_all(path);
        } else {
            let _ = fs::remove_file(path);
        }
        Ok(())
    }

    async fn rename(&self, old_file: &str, new_file: &str) -> anyhow::Result<()> {
        let old_p = Path::new(old_file);
        let new_p = Path::new(new_file);
        if let Some(parent) = new_p.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::rename(old_p, new_p)?;
        Ok(())
    }

    async fn symlink(&self, target: &str, link_path: &str) -> anyhow::Result<()> {
        let link_p = Path::new(link_path);
        if let Some(parent) = link_p.parent() {
            fs::create_dir_all(parent)?;
        }
        #[cfg(unix)]
        {
            let _ = fs::remove_file(link_p);
            std::os::unix::fs::symlink(target, link_p)?;
        }
        Ok(())
    }

    async fn hardlink(&self, target: &str, link_path: &str) -> anyhow::Result<()> {
        let link_p = Path::new(link_path);
        if let Some(parent) = link_p.parent() {
            fs::create_dir_all(parent)?;
        }
        let _ = fs::remove_file(link_p);
        fs::hard_link(target, link_p)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_file_transfer_standard_and_accel() {
        let dir = tempdir().unwrap();
        let src_path = dir.path().join("source.txt");
        let dst_path = dir.path().join("dest.txt");

        fs::write(&src_path, "hello world").unwrap();

        let mut config = Config::default();
        let transfer = FileTransfer::new(&config);

        let msg = Message::new(&format!("file://{}", dir.path().display()), "source.txt");

        // Standard copy
        let size = transfer.get(&msg, &dst_path).await.unwrap();
        assert_eq!(size, 11);
        assert_eq!(fs::read_to_string(&dst_path).unwrap(), "hello world");

        // Accelerated copy using cp
        let dst_path2 = dir.path().join("dest2.txt");
        config.options.insert("accelCpCommand".to_string(), "cp %s %d".to_string());
        let transfer_accel = FileTransfer::new(&config);
        let size2 = transfer_accel.get(&msg, &dst_path2).await.unwrap();
        assert_eq!(size2, 11);
        assert_eq!(fs::read_to_string(&dst_path2).unwrap(), "hello world");
    }
}
