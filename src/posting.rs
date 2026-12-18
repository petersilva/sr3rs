//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::block::{BlockManifestEntry, Blocks};
use crate::config::publisher::Publisher;
use crate::config::Config;
use crate::message::Message;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

/// Apply the per-publisher path, format, and base-URL adjustments used before
/// publishing a message.
pub fn adjust_post_message(message: &mut Message, publisher: &Publisher) {
    crate::info!(
        "message_adjust_post new_dir: {:?} new_file: {:?}",
        message.delete_on_post.get("new_dir").unwrap(),
        message.delete_on_post.get("new_file").unwrap()
    );

    let new_dir = match message.delete_on_post.get("new_dir") {
        Some(value) => value,
        None => {
            crate::error!("missing new_dir");
            return;
        }
    };

    let new_file = match message.delete_on_post.get("new_file") {
        Some(value) => value,
        None => {
            crate::error!("missing new_file");
            return;
        }
    };

    let new_full_path = PathBuf::from(new_dir).join(new_file);
    crate::info!(
        "message_adjust_post new_full_path: {:?}, post_base_url: {:?}, post_base_dir: {:?}",
        new_full_path,
        publisher.base_url,
        publisher.base_dir
    );

    let mut rel_path_updated = false;
    if let Some(base_dir) = &publisher.base_dir {
        match new_full_path.strip_prefix(base_dir) {
            Ok(new_rel_path) => {
                message.rel_path = new_rel_path.to_string_lossy().into_owned();
                rel_path_updated = true;
            }
            Err(_) => {
                crate::debug!("strip_prefix {:?} from {:?} failed", base_dir, new_full_path);
            }
        }
    }
    if !rel_path_updated {
        if let Some(new_rel_path) = message.delete_on_post.get("new_rel_path") {
            message.rel_path = new_rel_path.clone();
        }
    }
    message.delete_on_post.insert("format".to_string(), publisher.format.clone());

    // deferred: presence of message.delete_on_post.get("post_url") as an override.
    if let Some(base_url) = &publisher.base_url {
        message.base_url = base_url.clone();
    }

    // deferred: convert to windows backslashes in path.
    crate::info!("message_adjust_post new_rel_path: {:?}", message.rel_path);
}

/// Builds the same file advertisements used by `gather.file`, without requiring
/// its watcher, queue, or flow-callback machinery.
pub struct FileMessageBuilder<'a> {
    config: &'a Config,
    inode_map: Arc<Mutex<HashMap<(u64, u64), String>>>,
}

impl<'a> FileMessageBuilder<'a> {
    pub fn new(config: &'a Config, inode_map: Arc<Mutex<HashMap<(u64, u64), String>>>) -> Self {
        Self { config, inode_map }
    }

    pub fn make_messages(&self, path: &Path, base_dir: &Path) -> anyhow::Result<Vec<Message>> {
        let message = self.make_message(path, base_dir)?;
        let file_size = message
            .fields
            .get("size")
            .and_then(|size| size.parse::<u64>().ok())
            .unwrap_or(0);
        if !message.file_operation.is_empty() || file_size == 0 {
            return Ok(vec![message]);
        }

        let block_size = match self.config.block_size {
            0 => 50 * 1024 * 1024,
            1 => file_size,
            size => size,
        };
        if block_size == 0 || block_size >= file_size {
            return Ok(vec![message]);
        }

        let block_count = file_size.div_ceil(block_size);
        let identity_method = message
            .identity
            .get("method")
            .cloned()
            .unwrap_or_else(|| self.config.identity_method.clone());
        let mut manifest = BTreeMap::new();
        for number in 0..block_count {
            let offset = number * block_size;
            let length = block_size.min(file_size - offset);
            let identity = Message::compute_identity_range(path, &identity_method, offset, length)?;
            manifest.insert(
                number,
                BlockManifestEntry {
                    size: length,
                    identity: Some(serde_json::Value::String(identity)),
                },
            );
        }

        let mut messages = Vec::with_capacity(block_count as usize);
        for number in 0..block_count {
            let mut block_message = message.clone();
            let entry = manifest.get(&number).expect("block manifest was created for every block");
            block_message.fields.insert("size".to_string(), entry.size.to_string());
            block_message.identity.insert("method".to_string(), identity_method.clone());
            if let Some(identity) = entry.identity.as_ref().and_then(serde_json::Value::as_str) {
                block_message.identity.insert("value".to_string(), identity.to_string());
            }
            Blocks {
                method: "inplace".to_string(),
                size: block_size,
                number: Some(number as i64),
                manifest: manifest.clone(),
                count: None,
                remainder: None,
            }
            .write_to_message(&mut block_message)?;
            messages.push(block_message);
        }

        Ok(messages)
    }

    pub fn make_message(&self, path: &Path, base_dir: &Path) -> anyhow::Result<Message> {
        let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if file_name == "." || file_name == ".." {
            return Err(anyhow::anyhow!("Skipping . or .."));
        }
        let mut msg = Message::from_file(path, self.config, base_dir)?;

        if msg.file_operation.contains_key("directory") && msg.rel_path.is_empty() {
            return Err(anyhow::anyhow!("Skipping root directory"));
        }

        #[cfg(unix)]
        if let Ok(metadata) = fs::symlink_metadata(path) {
            use std::os::unix::fs::MetadataExt;
            let dev = metadata.dev();
            let ino = metadata.ino();
            let nlink = metadata.nlink();

            let mut map = self.inode_map.lock().unwrap();
            if nlink > 1 && !msg.file_operation.contains_key("link") && !msg.file_operation.contains_key("directory") {
                if let Some(target_rel) = map.get(&(dev, ino)) {
                    if target_rel != &msg.rel_path {
                        msg.file_operation.insert("hlink".to_string(), target_rel.clone());
                    }
                }
            }
            if !msg.rel_path.is_empty() {
                map.insert((dev, ino), msg.rel_path.clone());
            }
        }

        if self.config.inline && msg.file_operation.is_empty() {
            msg.put_content_inline(path, self.config.inline_byte_max);
        }

        if let Ok(metadata) = fs::metadata(path) {
            if metadata.is_file() {
                if let Ok(mtime) = metadata.modified() {
                    if let Ok(duration) = SystemTime::now().duration_since(mtime) {
                        if !self.config.file_age_min.is_zero() && duration < self.config.file_age_min {
                            crate::info!(
                                "GatherFile: file {} is too young (age {:.1}s < file_age_min {:?}), waiting in pending queue...",
                                path.display(),
                                duration.as_secs_f64(),
                                self.config.file_age_min
                            );
                            return Err(anyhow::anyhow!("File too young"));
                        }
                        if !self.config.file_age_max.is_zero() && duration > self.config.file_age_max {
                            return Err(anyhow::anyhow!("File too old"));
                        }
                    }
                }
                if self.config.file_size_max > 0 && metadata.len() > self.config.file_size_max {
                    return Err(anyhow::anyhow!("File size exceeds fileSizeMax"));
                }
            }
        }

        if msg.file_operation.is_empty() {
            let _ = msg.compute_identity(path, self.config);
        }

        Ok(msg)
    }

    pub fn make_remove_message(&self, path: &Path, base_dir: &Path, is_directory: bool) -> anyhow::Result<Message> {
        let abs_path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let abs_base = fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());

        let rel_path = match abs_path.strip_prefix(&abs_base) {
            Ok(rel) => rel.to_string_lossy().to_string(),
            Err(_) => match path.strip_prefix(base_dir) {
                Ok(rel) => rel.to_string_lossy().to_string(),
                Err(_) => path.file_name().unwrap_or_default().to_string_lossy().to_string(),
            },
        };
        let rel_path = rel_path.trim_start_matches('/').to_string();

        if rel_path.is_empty() || rel_path == "." {
            return Err(anyhow::anyhow!("Invalid rel_path for remove"));
        }

        let base_url = if let Some(ref pbu) = self.config.post_base_url {
            pbu.clone()
        } else {
            "file:/".to_string()
        };

        let mut msg = Message::new(&base_url, &rel_path);
        msg.file_operation.insert("remove".to_string(), "".to_string());
        if is_directory {
            msg.file_operation.insert("directory".to_string(), "".to_string());
        }
        msg.fields.insert(
            "pubTime".to_string(),
            chrono::Utc::now().format("%Y%m%dT%H%M%S.%f").to_string(),
        );
        msg.delete_on_post
            .insert("new_dir".to_string(), self.config.directory.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), rel_path);

        Ok(msg)
    }

    pub fn base_dir_for(&self, path: &Path) -> PathBuf {
        if let Some(ref pbd) = self.config.post_base_dir {
            let abs_path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
            let abs_pbd = fs::canonicalize(pbd).unwrap_or_else(|_| pbd.clone());
            if abs_path.starts_with(&abs_pbd) || path.starts_with(pbd) {
                return pbd.clone();
            }
        }

        let mut longest = PathBuf::from("/");
        let mut candidates = Vec::new();
        for p in &self.config.post_paths {
            if p.is_dir() {
                candidates.push(p.clone());
            }
        }
        for p in &self.config.path {
            if p.is_dir() {
                candidates.push(p.clone());
            }
        }
        candidates.push(self.config.directory.clone());

        let abs_path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        for base_dir in candidates {
            let abs_base = fs::canonicalize(&base_dir).unwrap_or_else(|_| base_dir.clone());
            if let Ok(rel) = abs_path.strip_prefix(&abs_base) {
                if !rel.as_os_str().is_empty() && abs_base.as_os_str().len() > longest.as_os_str().len() {
                    longest = abs_base;
                }
            } else if let Ok(rel) = path.strip_prefix(&base_dir) {
                if !rel.as_os_str().is_empty() && base_dir.as_os_str().len() > longest.as_os_str().len() {
                    longest = base_dir;
                }
            }
        }
        if longest == PathBuf::from("/") {
            if let Some(ref pbd) = self.config.post_base_dir {
                return pbd.clone();
            }
            if let Some(parent) = path.parent() {
                if parent != Path::new("") && parent != Path::new(".") {
                    return parent.to_path_buf();
                }
            }
            return self.config.directory.clone();
        }
        longest
    }
}
