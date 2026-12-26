//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::block::{BlockManifestEntry, Blocks};
use crate::config::publisher::Publisher;
use crate::config::Config;
use crate::message::{normalize_sftp_base_url, Message};
use crate::moth::publisher::MothPublisher;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

/// One operation submitted by a file-posting client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilePostEvent {
    Announce,
    RemoveFile,
    RemoveDirectory,
}

/// Configured file-publishing session that is independent of SubscribeFlow,
/// file watchers, transfers, and flow callbacks.
pub struct PostingService {
    config: Config,
    inode_map: Arc<Mutex<HashMap<(u64, u64), String>>>,
    publishers: Vec<MothPublisher>,
    min_post_interval: std::time::Duration,
    defer_to_exit: bool,
    skip_parent_open_files: bool,
    last_post: HashMap<PathBuf, std::time::Instant>,
    pending: HashMap<PathBuf, FilePostEvent>,
}

impl PostingService {
    /// Load one poster config by basename or config-root-relative path.
    pub async fn open(config_name: &str) -> anyhow::Result<Self> {
        shim_debug("resolving poster config");
        let config_root = std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or_else(|| anyhow::anyhow!("HOME is not set"))?
            .join(".config")
            .join("sr4p");
        let config_path = resolve_poster_config(&config_root, config_name)?;
        let mut config = Config::new_restricted(config_root);
        config.apply_component_defaults("post");
        config.load(
            config_path
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("poster config path is not valid UTF-8"))?,
        )?;
        config.finalize()?;
        shim_debug("poster config parsed; resolving publishers");
        Self::from_config(config).await
    }

    /// Create a posting session from an already-finalized config.
    pub async fn from_config(config: Config) -> anyhow::Result<Self> {
        if config.publishers.is_empty() {
            anyhow::bail!("posting config has no resolved publishers");
        }

        let mut publishers = Vec::with_capacity(config.publishers.len());
        for idx in 0..config.publishers.len() {
            shim_debug("connecting poster publisher");
            publishers.push(MothPublisher::connect_confirmed(&config, idx, true).await?);
            shim_debug("poster publisher connected");
        }

        let min_post_interval = config
            .options
            .get("shim_post_minterval")
            .or_else(|| config.options.get("shimPostMinterval"))
            .map(|value| crate::config::parse_duration(value))
            .unwrap_or_else(|| std::time::Duration::from_secs(5));
        let defer_to_exit = config
            .options
            .get("shim_defer_posting_to_exit")
            .or_else(|| config.options.get("shimDeferPostingToExit"))
            .map(|value| crate::config::is_true(value))
            .unwrap_or(false);
        let skip_parent_open_files = config
            .options
            .get("shim_skip_parent_open_files")
            .or_else(|| config.options.get("shimSkipParentOpenFiles"))
            .map(|value| crate::config::is_true(value))
            .unwrap_or(true);

        Ok(Self {
            config,
            inode_map: Arc::new(Mutex::new(HashMap::new())),
            publishers,
            min_post_interval,
            defer_to_exit,
            skip_parent_open_files,
            last_post: HashMap::new(),
            pending: HashMap::new(),
        })
    }

    /// Announce a file or publish a file/directory removal event.
    ///
    /// Returns the number of messages published, or zero when configured masks
    /// reject the path.
    pub async fn post(&mut self, path: &Path, event: FilePostEvent) -> anyhow::Result<usize> {
        let key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let now = std::time::Instant::now();
        if let Some(last) = self.last_post.get(&key) {
            if now.duration_since(*last) < self.min_post_interval {
                self.pending.insert(key, event);
                return Ok(0);
            }
        }
        self.last_post.insert(key.clone(), now);
        if self.defer_to_exit {
            self.pending.insert(key, event);
            return Ok(0);
        }

        self.post_now(path, event).await
    }

    /// Post immediately, leaving interval suppression and exit deferral to the caller.
    pub async fn post_immediate(&mut self, path: &Path, event: FilePostEvent) -> anyhow::Result<usize> {
        self.post_now(path, event).await
    }

    async fn post_now(&mut self, path: &Path, event: FilePostEvent) -> anyhow::Result<usize> {
        let builder = FileMessageBuilder::new(&self.config, self.inode_map.clone());
        let base_dir = builder.base_dir_for(path);
        let mut messages = match event {
            FilePostEvent::Announce => builder.make_messages(path, &base_dir)?,
            FilePostEvent::RemoveFile => vec![builder.make_remove_message(path, &base_dir, false)?],
            FilePostEvent::RemoveDirectory => vec![builder.make_remove_message(path, &base_dir, true)?],
        };

        self.publish_messages(&base_dir, &mut messages).await
    }

    /// Publish the new-path advertisement for a rename or hard link.
    pub async fn rename(&mut self, old_path: &Path, new_path: &Path, is_link: bool) -> anyhow::Result<usize> {
        let builder = FileMessageBuilder::new(&self.config, self.inode_map.clone());
        let base_dir = builder.base_dir_for(new_path);
        let old_rel_path = path_relative_to(old_path, &base_dir);
        let mut messages = builder.make_messages(new_path, &base_dir)?;

        let operation = if is_link { "hlink" } else { "rename" };
        for message in &mut messages {
            message.file_operation.insert(operation.to_string(), old_rel_path.clone());
        }

        self.publish_messages(&base_dir, &mut messages).await
    }

    /// Close all active publisher connections without deleting broker exchanges.
    pub async fn close(&mut self) {
        let _ = self.flush().await;
        for publisher in &mut self.publishers {
            let _ = publisher.moth.close().await;
        }
    }

    /// Publish any final events held by interval suppression or defer-to-exit.
    pub async fn flush(&mut self) -> anyhow::Result<usize> {
        let pending: Vec<(PathBuf, FilePostEvent)> = self.pending.drain().collect();
        let mut posted = 0;
        for (path, event) in pending {
            posted += self.post_now(&path, event).await?;
        }
        Ok(posted)
    }

    /// Whether the C shim should avoid posting files that were already open
    /// when the process started.
    pub fn skip_parent_open_files(&self) -> bool {
        self.skip_parent_open_files
    }

    /// Minimum interval used by the libc interposer's filename coalescer.
    pub fn shim_post_min_interval(&self) -> std::time::Duration {
        self.min_post_interval
    }

    /// Whether the libc interposer should defer remembered events until exit.
    pub fn shim_defer_to_exit(&self) -> bool {
        self.defer_to_exit
    }

    async fn publish_messages(&mut self, base_dir: &Path, messages: &mut [Message]) -> anyhow::Result<usize> {
        let mut posted = 0;
        for message in messages {
            if !self.accepts(message) {
                continue;
            }

            if let Some(source) = &self.config.source {
                message.fields.insert("source".to_string(), source.clone());
            }
            message
                .delete_on_post
                .insert("new_dir".to_string(), base_dir.to_string_lossy().to_string());
            message
                .delete_on_post
                .insert("new_file".to_string(), message.rel_path.clone());

            for (idx, publisher) in self.publishers.iter_mut().enumerate() {
                let mut outgoing = message.clone();
                adjust_post_message(&mut outgoing, &self.config.publishers[idx]);
                publisher.publish_until_success(&outgoing).await;
            }
            posted += 1;
        }
        Ok(posted)
    }

    fn accepts(&self, message: &Message) -> bool {
        let url_to_match = join_url(&message.base_url, &message.rel_path);
        for mask in &self.config.masks {
            if mask.matches(&url_to_match) {
                return mask.accepting;
            }
        }
        self.config.accept_unmatched
    }
}

fn shim_debug(message: &str) {
    if std::env::var("SR_SHIMDEBUG")
        .ok()
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(0)
        > 0
    {
        eprintln!("SR4P_POSTING_DEBUG {message}");
    }
}

fn resolve_poster_config(config_root: &Path, config_name: &str) -> anyhow::Result<PathBuf> {
    let name = Path::new(config_name);
    if name.is_absolute()
        || config_name.contains('\\')
        || !name
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    {
        anyhow::bail!("poster config must be a basename or config-root-relative path: {config_name:?}");
    }

    let canonical_root =
        fs::canonicalize(config_root).map_err(|e| anyhow::anyhow!("poster config root {}: {e}", config_root.display()))?;
    if name.components().count() > 1 {
        let mut candidates = vec![config_root.join(name)];
        if name.extension().is_none() {
            candidates.push(config_root.join(format!("{config_name}.conf")));
        }
        for candidate in candidates {
            if candidate.is_file() {
                let canonical = fs::canonicalize(&candidate)?;
                if canonical.starts_with(&canonical_root) {
                    return Ok(canonical);
                }
            }
        }
        anyhow::bail!("poster config {config_name:?} not found under {}", config_root.display());
    }

    let mut bases = vec![config_root.join("post"), config_root.join("cpost"), config_root.to_path_buf()];
    let mut candidates: Vec<PathBuf> = Vec::new();
    for base in bases.drain(..) {
        let path = base.join(name);
        candidates.push(path.clone());
        if path.extension().is_none() {
            candidates.push(base.join(format!("{config_name}.conf")));
        }
    }
    for candidate in candidates {
        if !candidate.is_file() {
            continue;
        }
        let canonical = fs::canonicalize(&candidate)?;
        if canonical.starts_with(&canonical_root) {
            return Ok(canonical);
        }
    }
    anyhow::bail!("poster config {config_name:?} not found under {}", config_root.display())
}

fn join_url(base_url: &str, rel_path: &str) -> String {
    match (base_url.ends_with('/'), rel_path.starts_with('/')) {
        (true, true) => format!("{}{}", base_url, &rel_path[1..]),
        (false, false) => format!("{}/{}", base_url, rel_path),
        _ => format!("{}{}", base_url, rel_path),
    }
}

fn path_relative_to(path: &Path, base_dir: &Path) -> String {
    let abs_path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let abs_base = fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
    abs_path
        .strip_prefix(&abs_base)
        .or_else(|_| path.strip_prefix(base_dir))
        .unwrap_or(path)
        .to_string_lossy()
        .trim_start_matches('/')
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poster_config_resolution_is_rooted_and_accepts_group_paths() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".config/sr4p");
        let post_dir = root.join("post");
        fs::create_dir_all(&post_dir).unwrap();
        let path = post_dir.join("shim.conf");
        fs::write(&path, "post_broker amqp://anonymous@localhost/").unwrap();
        let grouped_post_dir = root.join("hpc_mirroring/small/post");
        fs::create_dir_all(&grouped_post_dir).unwrap();
        let grouped_path = grouped_post_dir.join("shim.conf");
        fs::write(&grouped_path, "post_broker amqp://anonymous@localhost/").unwrap();

        assert_eq!(
            resolve_poster_config(&root, "shim.conf").unwrap(),
            fs::canonicalize(path).unwrap()
        );
        assert_eq!(
            resolve_poster_config(&root, "hpc_mirroring/small/post/shim.conf").unwrap(),
            fs::canonicalize(grouped_path).unwrap()
        );
        assert!(resolve_poster_config(&root, "../shim.conf").is_err());
    }
}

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
        message.base_url = normalize_sftp_base_url(base_url);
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
            normalize_sftp_base_url(pbu)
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
