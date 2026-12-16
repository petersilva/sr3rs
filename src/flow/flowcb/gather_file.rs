//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::block::{BlockManifestEntry, Blocks};
use crate::flow::flowcb::FlowCB;
use crate::flow::Worklist;
use crate::message::Message;
use crate::Config;
use async_trait::async_trait;
use notify::event::{AccessKind, AccessMode, RenameMode};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub enum FileWatcherEvent {
    Create(PathBuf),
    Modify(PathBuf),
    Move { src: PathBuf, dst: PathBuf },
    Remove(PathBuf),
    Mkdir(PathBuf),
    Rmdir(PathBuf),
    Symlink { path: PathBuf, target: String },
    Hardlink { path: PathBuf, target: String },
}

pub struct GatherFilePlugin {
    pub name: String,
    pub config: Config,
    pub primed: bool,
    pub initial_scan_done: bool,
    pub queued_messages: Vec<Message>,
    pub pending_paths: Vec<PathBuf>,
    pub watcher: Option<RecommendedWatcher>,
    pub rx: Option<mpsc::Receiver<anyhow::Result<FileWatcherEvent>>>,
    pub inode_map: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<(u64, u64), String>>>,
    pub pending_renames: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<usize, (PathBuf, std::time::Instant)>>>,
}

impl GatherFilePlugin {
    pub fn new(config: &Config) -> Self {
        let mut plugin = Self {
            name: "gather.file".to_string(),
            config: config.clone(),
            primed: false,
            initial_scan_done: false,
            queued_messages: Vec::new(),
            pending_paths: Vec::new(),
            watcher: None,
            rx: None,
            inode_map: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            pending_renames: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        };
        plugin.load_inode_map();
        plugin
    }

    /// Roots to scan/watch for input files. `path` is an input option, while
    /// `directory` is the output location. Keep the directory fallback for
    /// existing configs that use it as their gather root.
    fn input_paths(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        for path in self.config.post_paths.iter().chain(&self.config.path) {
            if !paths.contains(path) {
                paths.push(path.clone());
            }
        }

        if paths.is_empty() && self.config.directory != Path::new(".") {
            paths.push(self.config.directory.clone());
        }

        paths
    }

    fn get_state_path(&self) -> Option<PathBuf> {
        let configname = self.config.configname.as_deref().unwrap_or("default");
        let dir = crate::config::paths::get_user_cache_dir(self.config.host_dir.as_deref())
            .join(&self.config.component)
            .join(configname);
        let _ = fs::create_dir_all(&dir);
        Some(dir.join("inode_map.json"))
    }

    fn load_inode_map(&mut self) {
        if let Some(path) = self.get_state_path() {
            if path.exists() {
                if let Ok(content) = fs::read_to_string(&path) {
                    if let Ok(raw_map) = serde_json::from_str::<std::collections::HashMap<String, String>>(&content) {
                        let mut map = self.inode_map.lock().unwrap();
                        for (k, v) in raw_map {
                            let parts: Vec<&str> = k.split(':').collect();
                            if parts.len() == 2 {
                                if let (Ok(dev), Ok(ino)) = (parts[0].parse::<u64>(), parts[1].parse::<u64>()) {
                                    map.insert((dev, ino), v);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn save_inode_map(&self) {
        if let Some(path) = self.get_state_path() {
            let mut raw_map = std::collections::HashMap::new();
            let map = self.inode_map.lock().unwrap();
            for ((dev, ino), rel_path) in map.iter() {
                raw_map.insert(format!("{}:{}", dev, ino), rel_path.clone());
            }
            if let Ok(content) = serde_json::to_string_pretty(&raw_map) {
                let _ = fs::write(path, content);
            }
        }
    }

    fn walk_priming(&mut self, dir: &Path, base_dir: &Path) {
        let abs_base = fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());

        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let is_symlink = entry.file_type().map(|ft| ft.is_symlink()).unwrap_or(false);

                #[cfg(unix)]
                if let Ok(metadata) = fs::symlink_metadata(&path) {
                    use std::os::unix::fs::MetadataExt;
                    let abs_p = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
                    let rel_p = abs_p
                        .strip_prefix(&abs_base)
                        .or_else(|_| path.strip_prefix(base_dir))
                        .unwrap_or(&path);
                    self.inode_map.lock().unwrap().insert(
                        (metadata.dev(), metadata.ino()),
                        rel_p.to_string_lossy().trim_start_matches('/').to_string(),
                    );
                }

                if path.is_dir() && !is_symlink {
                    self.walk_priming(&path, base_dir);
                }
            }
        }
    }

    /// longest_base_dir
    /// walk the self.config.post_paths,
    /// look for the value of each on in path;
    /// return the longest post_path that is in path.
    fn longest_base_dir(&self, path: &Path) -> PathBuf {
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

    pub fn walk(&mut self, dir: &Path, base_dir: &Path) -> Vec<Message> {
        let mut messages = Vec::new();
        if dir.is_file() {
            match self.make_messages(dir, base_dir) {
                Ok(mut msgs) => messages.append(&mut msgs),
                Err(_) => {
                    if !self.pending_paths.contains(&dir.to_path_buf()) {
                        self.pending_paths.push(dir.to_path_buf());
                    }
                }
            }
            return messages;
        }

        let is_root = fs::canonicalize(dir)
            .and_then(|cd| fs::canonicalize(base_dir).map(|cb| cd == cb))
            .unwrap_or_else(|_| dir == base_dir);

        if !is_root {
            match self.make_messages(dir, base_dir) {
                Ok(mut msgs) => messages.append(&mut msgs),
                Err(_) => {
                    if !self.pending_paths.contains(&dir.to_path_buf()) {
                        self.pending_paths.push(dir.to_path_buf());
                    }
                }
            }
        }

        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let is_symlink = entry.file_type().map(|ft| ft.is_symlink()).unwrap_or(false);

                if is_symlink && !self.config.follow_symlinks {
                    match self.make_messages(&path, base_dir) {
                        Ok(mut msgs) => messages.append(&mut msgs),
                        Err(_) => {
                            if !self.pending_paths.contains(&path) {
                                self.pending_paths.push(path);
                            }
                        }
                    }
                } else if path.is_dir() {
                    if self.config.recursive {
                        let mut sub = self.walk(&path, base_dir);
                        messages.append(&mut sub);
                    }
                } else if path.is_file() || is_symlink {
                    match self.make_messages(&path, base_dir) {
                        Ok(mut msgs) => messages.append(&mut msgs),
                        Err(_) => {
                            if !self.pending_paths.contains(&path) {
                                self.pending_paths.push(path);
                            }
                        }
                    }
                }
            }
        }
        messages
    }

    fn make_messages(&mut self, path: &Path, base_dir: &Path) -> anyhow::Result<Vec<Message>> {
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

    fn make_message(&mut self, path: &Path, base_dir: &Path) -> anyhow::Result<Message> {
        // Skip hidden files/directories
        let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if file_name == "." || file_name == ".." {
            return Err(anyhow::anyhow!("Skipping . or .."));
        }
        let bd = base_dir;
        let mut msg = Message::from_file(path, &self.config, &bd)?;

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

        // Check age for regular files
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

        // Calculate identity only for ordinary data files after all age/size checks pass
        if msg.file_operation.is_empty() {
            let _ = msg.compute_identity(path, &self.config);
        }

        Ok(msg)
    }

    fn make_remove_message(&self, path: &Path, base_dir: &Path, is_directory: bool) -> anyhow::Result<Message> {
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

    fn setup_watcher(&mut self) -> anyhow::Result<()> {
        if self.config.force_polling {
            crate::info!("GatherFile: force_polling is True, using periodic scans.");
            return Ok(());
        }

        let input_paths = self.input_paths();
        if self.config.sleep.is_zero() || input_paths.is_empty() {
            return Ok(());
        }

        let (tx, rx) = mpsc::channel(10240);
        let tx_clone = tx.clone();
        let inode_map_clone = self.inode_map.clone();
        let pending_renames_clone = self.pending_renames.clone();

        let mut watcher = RecommendedWatcher::new(
            move |res: notify::Result<Event>| {
                match res {
                    Ok(event) => {
                        match event.kind {
                            // Ignore read/open/close-nowrite access events and metadata updates (e.g. cclean reading/statting files)
                            EventKind::Access(AccessKind::Close(AccessMode::Read))
                            | EventKind::Access(AccessKind::Open(_))
                            | EventKind::Access(AccessKind::Read)
                            | EventKind::Modify(notify::event::ModifyKind::Metadata(_)) => {}

                            EventKind::Remove(notify::event::RemoveKind::Folder) => {
                                for path in event.paths {
                                    if let Err(e) = tx_clone.try_send(Ok(FileWatcherEvent::Rmdir(path))) {
                                        crate::warn!("GatherFile: watcher rmdir event dropped (channel full): {}", e);
                                    }
                                }
                            }

                            EventKind::Remove(_) => {
                                for path in event.paths {
                                    if let Err(e) = tx_clone.try_send(Ok(FileWatcherEvent::Remove(path))) {
                                        crate::warn!("GatherFile: watcher removal event dropped (channel full): {}", e);
                                    }
                                }
                            }

                            EventKind::Modify(notify::event::ModifyKind::Name(mode)) => {
                                if event.paths.len() >= 2 {
                                    let src = event.paths[0].clone();
                                    let dst = event.paths[1].clone();
                                    if let Err(e) = tx_clone.try_send(Ok(FileWatcherEvent::Move { src, dst })) {
                                        crate::warn!("GatherFile: watcher move event dropped (channel full): {}", e);
                                    }
                                } else if let Some(cookie) = event.attrs.tracker() {
                                    let mut map = pending_renames_clone.lock().unwrap();
                                    match mode {
                                        RenameMode::From => {
                                            if let Some(path) = event.paths.first() {
                                                map.insert(cookie, (path.clone(), std::time::Instant::now()));
                                            }
                                        }
                                        RenameMode::To => {
                                            if let Some(dst) = event.paths.first() {
                                                if let Some((src, _)) = map.remove(&cookie) {
                                                    if let Err(e) =
                                                        tx_clone.try_send(Ok(FileWatcherEvent::Move { src, dst: dst.clone() }))
                                                    {
                                                        crate::warn!(
                                                            "GatherFile: watcher move event dropped (channel full): {}",
                                                            e
                                                        );
                                                    }
                                                } else {
                                                    let is_sym = fs::symlink_metadata(dst)
                                                        .map(|m| m.file_type().is_symlink())
                                                        .unwrap_or(false);
                                                    let evt = if is_sym {
                                                        let target = fs::read_link(dst)
                                                            .map(|p| p.to_string_lossy().to_string())
                                                            .unwrap_or_default();
                                                        FileWatcherEvent::Symlink {
                                                            path: dst.clone(),
                                                            target,
                                                        }
                                                    } else if dst.is_dir() {
                                                        FileWatcherEvent::Mkdir(dst.clone())
                                                    } else {
                                                        FileWatcherEvent::Modify(dst.clone())
                                                    };
                                                    if let Err(e) = tx_clone.try_send(Ok(evt)) {
                                                        crate::warn!("GatherFile: watcher event dropped (channel full): {}", e);
                                                    }
                                                }
                                            }
                                        }
                                        _ => {
                                            if let Some(path) = event.paths.first() {
                                                if let Some((src, _)) = map.remove(&cookie) {
                                                    if let Err(e) =
                                                        tx_clone.try_send(Ok(FileWatcherEvent::Move { src, dst: path.clone() }))
                                                    {
                                                        crate::warn!(
                                                            "GatherFile: watcher move event dropped (channel full): {}",
                                                            e
                                                        );
                                                    }
                                                } else {
                                                    map.insert(cookie, (path.clone(), std::time::Instant::now()));
                                                }
                                            }
                                        }
                                    }
                                } else {
                                    for path in event.paths {
                                        let is_sym = fs::symlink_metadata(&path)
                                            .map(|m| m.file_type().is_symlink())
                                            .unwrap_or(false);
                                        let evt = if is_sym {
                                            let target = fs::read_link(&path)
                                                .map(|p| p.to_string_lossy().to_string())
                                                .unwrap_or_default();
                                            FileWatcherEvent::Symlink { path, target }
                                        } else if path.is_dir() {
                                            FileWatcherEvent::Mkdir(path)
                                        } else {
                                            FileWatcherEvent::Modify(path)
                                        };
                                        if let Err(e) = tx_clone.try_send(Ok(evt)) {
                                            crate::warn!("GatherFile: watcher event dropped (channel full): {}", e);
                                        }
                                    }
                                }
                            }

                            EventKind::Create(notify::event::CreateKind::Folder) => {
                                for path in event.paths {
                                    if let Err(e) = tx_clone.try_send(Ok(FileWatcherEvent::Mkdir(path))) {
                                        crate::warn!("GatherFile: watcher mkdir event dropped (channel full): {}", e);
                                    }
                                }
                            }

                            EventKind::Create(_)
                            | EventKind::Access(AccessKind::Close(AccessMode::Write))
                            | EventKind::Access(AccessKind::Close(AccessMode::Any)) => {
                                for path in event.paths {
                                    let is_sym = fs::symlink_metadata(&path)
                                        .map(|m| m.file_type().is_symlink())
                                        .unwrap_or(false);
                                    let evt = if is_sym {
                                        let target = fs::read_link(&path)
                                            .map(|p| p.to_string_lossy().to_string())
                                            .unwrap_or_default();
                                        FileWatcherEvent::Symlink { path, target }
                                    } else if path.is_dir() {
                                        FileWatcherEvent::Mkdir(path)
                                    } else {
                                        let mut hlink_target = None;
                                        #[cfg(unix)]
                                        if let Ok(metadata) = fs::symlink_metadata(&path) {
                                            use std::os::unix::fs::MetadataExt;
                                            if metadata.nlink() > 1 {
                                                let map = inode_map_clone.lock().unwrap();
                                                if let Some(target_rel) = map.get(&(metadata.dev(), metadata.ino())) {
                                                    hlink_target = Some(target_rel.clone());
                                                }
                                            }
                                        }

                                        if let Some(target) = hlink_target {
                                            FileWatcherEvent::Hardlink { path, target }
                                        } else {
                                            FileWatcherEvent::Create(path)
                                        }
                                    };
                                    if let Err(e) = tx_clone.try_send(Ok(evt)) {
                                        crate::warn!("GatherFile: watcher event dropped (channel full): {}", e);
                                    }
                                }
                            }

                            _ => {}
                        }
                    }
                    Err(e) => {
                        let _ = tx_clone.try_send(Err(anyhow::anyhow!("Watcher error: {}", e)));
                    }
                }
            },
            notify::Config::default(),
        )?;

        let mode = if self.config.recursive {
            RecursiveMode::Recursive
        } else {
            RecursiveMode::NonRecursive
        };

        let mut watched_any = false;
        for path in input_paths {
            if path.exists() {
                watcher.watch(&path, mode)?;
                crate::info!("GatherFile: kernel-level watcher active on {}", path.display());
                watched_any = true;
            } else {
                crate::warn!("GatherFile: input path {} does not exist, cannot watch it.", path.display());
            }
        }

        if watched_any {
            self.watcher = Some(watcher);
            self.rx = Some(rx);
        }

        Ok(())
    }
}

#[async_trait]
impl FlowCB for GatherFilePlugin {
    fn name(&self) -> &str {
        &self.name
    }

    fn has_pending_retries(&self) -> bool {
        !self.pending_paths.is_empty() || !self.queued_messages.is_empty()
    }

    async fn on_start(&mut self) -> anyhow::Result<()> {
        self.queued_messages.clear();
        self.pending_paths.clear();
        self.primed = false;
        self.initial_scan_done = false;
        self.load_inode_map();

        if !self.config.sleep.is_zero() {
            for path in self.input_paths() {
                if path.is_dir() {
                    self.walk_priming(&path, &path);
                }
            }
        }

        if !self.config.sleep.is_zero() {
            let _ = self.setup_watcher();
        }
        Ok(())
    }

    async fn on_housekeeping(&self) -> anyhow::Result<()> {
        self.save_inode_map();
        Ok(())
    }

    async fn on_stop(&mut self) -> anyhow::Result<()> {
        self.save_inode_map();
        self.watcher = None;
        self.rx = None;
        Ok(())
    }

    async fn gather(&mut self, worklist: &mut Worklist) -> anyhow::Result<()> {
        let batch_size = self.config.batch as usize;

        // 1. Drain internal queue first
        if !self.queued_messages.is_empty() {
            let to_take = self.queued_messages.len().min(batch_size);
            let drained: Vec<_> = self.queued_messages.drain(0..to_take).collect();
            worklist.incoming.extend(drained);
            return Ok(());
        }

        // Try setting up watcher if not active yet and sleep > 0
        if !self.config.sleep.is_zero() && self.watcher.is_none() && self.rx.is_none() {
            let _ = self.setup_watcher();
        }

        // 2. Process pending retry paths from earlier events
        if !self.pending_paths.is_empty() {
            let mut remaining = Vec::new();
            let paths = std::mem::take(&mut self.pending_paths);
            for path in paths {
                let base_dir = self.longest_base_dir(&path);
                if path.exists() || fs::symlink_metadata(&path).is_ok() {
                    if path.is_dir() {
                        let walked = self.walk(&path, &base_dir);
                        worklist.incoming.extend(walked);
                    } else {
                        match self.make_messages(&path, &base_dir) {
                            Ok(messages) => {
                                worklist.incoming.extend(messages);
                            }
                            Err(_) => {
                                remaining.push(path);
                            }
                        }
                    }
                }
            }
            self.pending_paths = remaining;
            if !worklist.incoming.is_empty() {
                return Ok(());
            }
        }

        // 3. Initial scan (runs only once when initial_scan_done is false)
        if !self.initial_scan_done {
            let mut messages = Vec::new();

            for path in self.input_paths() {
                if path.exists() {
                    let base_dir = self.longest_base_dir(&path);
                    // `walk` also handles a single-file path and queues it
                    // in `pending_paths` when a check such as fileAgeMin
                    // temporarily prevents message creation.
                    messages.extend(self.walk(&path, &base_dir));
                } else {
                    crate::warn!("GatherFile: input path does not exist: {}", path.display());
                }
            }

            if self.config.sleep > std::time::Duration::ZERO && !self.config.post_on_start && self.config.post_paths.is_empty() {
                crate::info!(
                    "GatherFile: initial scan done, ignoring {} existing files in daemon mode (post_on_start is False)",
                    messages.len()
                );
                self.initial_scan_done = true;
                self.primed = true;
                return Ok(());
            }

            self.initial_scan_done = true;

            if !messages.is_empty() {
                crate::debug!("GatherFile: adding {} messages to queue", messages.len());
                if messages.len() > batch_size {
                    worklist.incoming.extend(messages.drain(0..batch_size));
                    self.queued_messages.extend(messages);
                } else {
                    worklist.incoming.extend(messages);
                }
            }
            self.primed = true;
            return Ok(());
        }

        // 4. Process kernel events if available
        if let Some(mut rx) = self.rx.take() {
            let mut count = 0;
            let mut seen_in_batch = std::collections::HashSet::new();

            while count < batch_size {
                match rx.try_recv() {
                    Ok(Ok(FileWatcherEvent::Create(path))) | Ok(Ok(FileWatcherEvent::Modify(path))) => {
                        if !seen_in_batch.insert(path.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&path);
                        if path.exists() || fs::symlink_metadata(&path).is_ok() {
                            if path.is_dir() {
                                let walked = self.walk(&path, &base_dir);
                                count += walked.len();
                                worklist.incoming.extend(walked);
                            } else {
                                match self.make_messages(&path, &base_dir) {
                                    Ok(messages) => {
                                        count += messages.len();
                                        worklist.incoming.extend(messages);
                                    }
                                    Err(_) => {
                                        if !self.pending_paths.contains(&path) {
                                            self.pending_paths.push(path);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(Ok(FileWatcherEvent::Symlink { path, target })) => {
                        if !seen_in_batch.insert(path.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&path);
                        if let Ok(mut messages) = self.make_messages(&path, &base_dir) {
                            for msg in &mut messages {
                                if !target.is_empty() {
                                    msg.file_operation.insert("link".to_string(), target.clone());
                                }
                            }
                            count += messages.len();
                            worklist.incoming.extend(messages);
                        } else if !self.pending_paths.contains(&path) {
                            self.pending_paths.push(path);
                        }
                    }
                    Ok(Ok(FileWatcherEvent::Hardlink { path, target })) => {
                        if !seen_in_batch.insert(path.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&path);
                        if let Ok(mut messages) = self.make_messages(&path, &base_dir) {
                            for msg in &mut messages {
                                if !target.is_empty() {
                                    msg.file_operation.insert("hlink".to_string(), target.clone());
                                }
                            }
                            count += messages.len();
                            worklist.incoming.extend(messages);
                        } else if !self.pending_paths.contains(&path) {
                            self.pending_paths.push(path);
                        }
                    }
                    Ok(Ok(FileWatcherEvent::Mkdir(path))) => {
                        if !seen_in_batch.insert(path.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&path);
                        if path.exists() {
                            let walked = self.walk(&path, &base_dir);
                            count += walked.len();
                            worklist.incoming.extend(walked);
                        }
                    }
                    Ok(Ok(FileWatcherEvent::Move { src, dst })) => {
                        if !seen_in_batch.insert(dst.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&dst);
                        let abs_src = fs::canonicalize(&src).unwrap_or_else(|_| src.clone());
                        let abs_base = fs::canonicalize(&base_dir).unwrap_or_else(|_| base_dir.clone());
                        let src_rel = abs_src
                            .strip_prefix(&abs_base)
                            .or_else(|_| src.strip_prefix(&base_dir))
                            .unwrap_or(&src)
                            .to_string_lossy()
                            .trim_start_matches('/')
                            .to_string();

                        if let Ok(mut messages) = self.make_messages(&dst, &base_dir) {
                            for msg in &mut messages {
                                msg.file_operation.insert("rename".to_string(), src_rel.clone());
                            }
                            count += messages.len();
                            worklist.incoming.extend(messages);
                        } else if !self.pending_paths.contains(&dst) {
                            self.pending_paths.push(dst);
                        }
                    }
                    Ok(Ok(FileWatcherEvent::Remove(path))) => {
                        if !seen_in_batch.insert(path.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&path);
                        if let Ok(msg) = self.make_remove_message(&path, &base_dir, false) {
                            worklist.incoming.push(msg);
                            count += 1;
                        }
                    }
                    Ok(Ok(FileWatcherEvent::Rmdir(path))) => {
                        if !seen_in_batch.insert(path.clone()) {
                            continue;
                        }
                        let base_dir = self.longest_base_dir(&path);
                        if let Ok(msg) = self.make_remove_message(&path, &base_dir, true) {
                            worklist.incoming.push(msg);
                            count += 1;
                        }
                    }
                    Ok(Err(e)) => {
                        crate::error!("GatherFile: watcher channel error: {}", e);
                        break;
                    }
                    Err(_) => break, // Empty
                }
            }
            self.rx = Some(rx);

            // Check for timed-out From rename events (files moved out of the watched tree)
            let expired: Vec<PathBuf> = {
                let mut map = self.pending_renames.lock().unwrap();
                let now = std::time::Instant::now();
                let mut expired_keys = Vec::new();
                let mut expired_paths = Vec::new();
                for (&k, (path, time)) in map.iter() {
                    if now.duration_since(*time).as_millis() > 1000 {
                        expired_keys.push(k);
                        expired_paths.push(path.clone());
                    }
                }
                for k in expired_keys {
                    map.remove(&k);
                }
                expired_paths
            };

            for path in expired {
                if !seen_in_batch.insert(path.clone()) {
                    continue;
                }
                let base_dir = self.longest_base_dir(&path);
                if let Ok(msg) = self.make_remove_message(&path, &base_dir, false) {
                    worklist.incoming.push(msg);
                    count += 1;
                }
            }

            // Process pending paths collected from watcher events or previous attempts
            if !self.pending_paths.is_empty() {
                let mut remaining = Vec::new();
                let paths = std::mem::take(&mut self.pending_paths);
                for path in paths {
                    let base_dir = self.longest_base_dir(&path);
                    if path.exists() || fs::symlink_metadata(&path).is_ok() {
                        if path.is_dir() {
                            let walked = self.walk(&path, &base_dir);
                            worklist.incoming.extend(walked);
                        } else {
                            match self.make_messages(&path, &base_dir) {
                                Ok(messages) => {
                                    count += messages.len();
                                    worklist.incoming.extend(messages);
                                }
                                Err(_) => {
                                    remaining.push(path);
                                }
                            }
                        }
                    }
                }
                self.pending_paths = remaining;
            }

            if count > 0 || !worklist.incoming.is_empty() {
                return Ok(());
            }
        }

        // 4. Fallback/Reset for next polling cycle if no watcher
        if self.watcher.is_none() && self.primed {
            if !self.config.sleep.is_zero() {
                self.primed = false;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_block_size_generates_one_message_per_inplace_block() {
        let dir = tempdir().unwrap();
        let file_path = dir.path().join("large.bin");
        fs::write(&file_path, vec![b'x'; 450]).unwrap();

        let mut config = Config::default();
        config.block_size = 200;
        config.identity_method = "sha512".to_string();
        let mut plugin = GatherFilePlugin::new(&config);

        let messages = plugin.make_messages(&file_path, dir.path()).unwrap();

        assert_eq!(messages.len(), 3);
        let first = Blocks::from_message(&messages[0]).unwrap().unwrap();
        assert_eq!(first.method, "inplace");
        assert_eq!(first.size, 200);
        assert_eq!(first.number, Some(0));
        assert_eq!(first.manifest[&0].size, 200);
        assert_eq!(first.manifest[&1].size, 200);
        assert_eq!(first.manifest[&2].size, 50);

        for (number, message) in messages.iter().enumerate() {
            let blocks = Blocks::from_message(message).unwrap().unwrap();
            assert_eq!(blocks.number, Some(number as i64));
            assert_eq!(
                message.fields.get("size").map(String::as_str),
                Some(blocks.manifest[&(number as u64)].size.to_string().as_str())
            );
            assert_eq!(
                message.identity.get("value").map(String::as_str),
                blocks.manifest[&(number as u64)]
                    .identity
                    .as_ref()
                    .and_then(serde_json::Value::as_str)
            );
        }
    }

    #[test]
    fn test_walk_directory_messages() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let sub_dir = base_dir.join("sub_folder");
        fs::create_dir_all(&sub_dir).unwrap();
        let file_path = sub_dir.join("test_file.txt");
        fs::write(&file_path, "hello world").unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();
        config.recursive = true;

        let mut plugin = GatherFilePlugin::new(&config);
        let messages = plugin.walk(&base_dir, &base_dir);

        // Expect 2 messages: 1 for sub_folder directory and 1 for test_file.txt file
        assert_eq!(messages.len(), 2);
        let dir_msg = messages.iter().find(|m| m.file_operation.contains_key("directory"));
        assert!(dir_msg.is_some());
        assert_eq!(dir_msg.unwrap().rel_path, "sub_folder");

        let file_msg = messages.iter().find(|m| !m.file_operation.contains_key("directory"));
        assert!(file_msg.is_some());
        assert_eq!(file_msg.unwrap().rel_path, "sub_folder/test_file.txt");
    }

    /// `rel_path` must not depend on which call site built the message.
    ///
    /// The initial scan walked with `base_dir = config.directory`, while every
    /// other call site goes through `longest_base_dir`, which yields
    /// `post_base_dir`.  For `post_base_url = file:/` that is `/`, so the same
    /// file came out of the scan as `sub_folder/test_file.txt` and out of the
    /// watcher as `tmp/<rand>/sub_folder/test_file.txt`.  nodupe keys its cache
    /// on `rel_path`, so the two spellings became two cache entries and the file
    /// was posted once per spelling (restart_server tests 33/34).
    #[tokio::test]
    async fn test_initial_scan_rel_path_matches_other_call_sites() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let sub_dir = base_dir.join("sub_folder");
        fs::create_dir_all(&sub_dir).unwrap();
        let file_path = sub_dir.join("test_file.txt");
        fs::write(&file_path, "hello world").unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();
        // What `post_base_url = file:/` derives into `post_base_dir` (config.rs).
        config.post_base_dir = Some(PathBuf::from("/"));
        // Zero sleep: no watcher, and the "ignore existing files" discard at the
        // end of the initial scan is gated on `sleep > 0`.
        config.sleep = std::time::Duration::ZERO;
        config.post_on_start = true;

        let mut plugin = GatherFilePlugin::new(&config);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        let scanned = worklist
            .incoming
            .iter()
            .find(|m| !m.file_operation.contains_key("directory"))
            .map(|m| m.rel_path.clone())
            .expect("initial scan should produce a message for the file");

        // The same file through the path every other call site uses.
        let base = plugin.longest_base_dir(&file_path);
        let via_longest_base_dir = plugin.make_message(&file_path, &base).unwrap().rel_path;

        assert_eq!(
            scanned, via_longest_base_dir,
            "initial scan gave rel_path {:?}, longest_base_dir gave {:?}",
            scanned, via_longest_base_dir
        );
    }

    #[tokio::test]
    async fn test_configured_path_roots_are_scanned_separately_from_directory() {
        let temp = tempdir().unwrap();
        let base_dir = temp.path();
        let path_one = base_dir.join("configured-one");
        let path_two = base_dir.join("configured-two");
        let cli_path = base_dir.join("cli-path");
        let output_dir = base_dir.join("output");

        fs::create_dir_all(&path_one).unwrap();
        fs::create_dir_all(&path_two).unwrap();
        fs::create_dir_all(&cli_path).unwrap();
        fs::create_dir_all(&output_dir).unwrap();
        fs::write(path_one.join("one.txt"), "one").unwrap();
        fs::write(path_two.join("two.txt"), "two").unwrap();
        fs::write(cli_path.join("cli.txt"), "cli").unwrap();
        fs::write(output_dir.join("must-not-be-posted.txt"), "output").unwrap();

        let mut config = Config::default();
        config.component = "watch".to_string();
        config.path = vec![path_one.clone(), path_two.clone()];
        config.post_paths = vec![cli_path.clone()];
        config.directory = output_dir.clone();
        config.post_base_dir = Some(base_dir.to_path_buf());
        config.sleep = std::time::Duration::from_secs(60);
        config.post_on_start = true;

        let mut plugin = GatherFilePlugin::new(&config);
        assert_eq!(plugin.input_paths(), vec![cli_path.clone(), path_one, path_two]);
        plugin.setup_watcher().unwrap();
        assert!(plugin.watcher.is_some(), "all configured input roots should be watchable");

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        let mut file_paths: Vec<String> = worklist
            .incoming
            .iter()
            .filter(|message| !message.file_operation.contains_key("directory"))
            .map(|message| message.rel_path.clone())
            .collect();
        file_paths.sort();
        assert_eq!(
            file_paths,
            vec!["cli-path/cli.txt", "configured-one/one.txt", "configured-two/two.txt",]
        );
    }

    #[tokio::test]
    async fn test_initial_scan_queues_too_young_single_file_input() {
        let temp = tempdir().unwrap();
        let input_file = temp.path().join("input/young.txt");
        fs::create_dir_all(input_file.parent().unwrap()).unwrap();
        fs::write(&input_file, "young").unwrap();

        let mut config = Config::default();
        config.post_paths = vec![input_file.clone()];
        config.directory = temp.path().join("output");
        config.file_age_min = std::time::Duration::from_secs(60);

        let mut plugin = GatherFilePlugin::new(&config);
        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        assert!(worklist.incoming.is_empty());
        assert_eq!(plugin.pending_paths, vec![input_file]);
        assert!(plugin.has_pending_retries());
    }

    #[tokio::test]
    async fn test_gather_directory_event() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let sub_dir = base_dir.join("created_dir");
        fs::create_dir_all(&sub_dir).unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();

        let mut plugin = GatherFilePlugin::new(&config);
        plugin.initial_scan_done = true;
        plugin.primed = true;

        let (tx, rx) = mpsc::channel(100);
        tx.send(Ok(FileWatcherEvent::Mkdir(sub_dir.clone()))).await.unwrap();
        plugin.rx = Some(rx);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        assert_eq!(worklist.incoming.len(), 1);
        let msg = &worklist.incoming[0];
        assert!(msg.file_operation.contains_key("directory"));
        assert_eq!(msg.rel_path, "created_dir");
    }

    #[tokio::test]
    async fn test_gather_file_age_min_pending_retry() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let file_path = base_dir.join("young_file.txt");
        fs::write(&file_path, "young content").unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();
        config.file_age_min = std::time::Duration::from_secs(1); // 1 second minimum age

        let mut plugin = GatherFilePlugin::new(&config);
        plugin.initial_scan_done = true;
        plugin.primed = true;

        // Simulate receiving inotify event for young_file.txt
        let (tx, rx) = mpsc::channel(100);
        tx.send(Ok(FileWatcherEvent::Create(file_path.clone()))).await.unwrap();
        plugin.rx = Some(rx);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        // Should be rejected initially because age < 1.0s, and added to pending_paths
        assert_eq!(worklist.incoming.len(), 0);
        assert_eq!(plugin.pending_paths.len(), 1);
        assert_eq!(plugin.pending_paths[0], file_path);

        // Sleep to let file age past file_age_min threshold
        tokio::time::sleep(tokio::time::Duration::from_millis(1100)).await;

        let mut worklist2 = Worklist::new();
        plugin.gather(&mut worklist2).await.unwrap();

        // Now that file is old enough, pending_paths should be processed and announced
        assert_eq!(worklist2.incoming.len(), 1);
        assert_eq!(worklist2.incoming[0].rel_path, "young_file.txt");
        assert_eq!(plugin.pending_paths.len(), 0);
    }

    #[tokio::test]
    async fn test_gather_removal_event() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let file_path = base_dir.join("deleted_file.txt");

        let mut config = Config::default();
        config.directory = base_dir.clone();

        let mut plugin = GatherFilePlugin::new(&config);
        plugin.initial_scan_done = true;
        plugin.primed = true;

        let (tx, rx) = mpsc::channel(100);
        tx.send(Ok(FileWatcherEvent::Remove(file_path.clone()))).await.unwrap();
        plugin.rx = Some(rx);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        assert_eq!(worklist.incoming.len(), 1);
        let msg = &worklist.incoming[0];
        assert!(msg.file_operation.contains_key("remove"));
        assert!(!msg.file_operation.contains_key("directory"));
        assert_eq!(msg.rel_path, "deleted_file.txt");
    }

    #[tokio::test]
    async fn test_gather_rmdir_event() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let sub_dir = base_dir.join("deleted_subdir");

        let mut config = Config::default();
        config.directory = base_dir.clone();

        let mut plugin = GatherFilePlugin::new(&config);
        plugin.initial_scan_done = true;
        plugin.primed = true;

        let (tx, rx) = mpsc::channel(100);
        tx.send(Ok(FileWatcherEvent::Rmdir(sub_dir.clone()))).await.unwrap();
        plugin.rx = Some(rx);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        assert_eq!(worklist.incoming.len(), 1);
        let msg = &worklist.incoming[0];
        assert!(msg.file_operation.contains_key("remove"));
        assert!(msg.file_operation.contains_key("directory"));
        assert_eq!(msg.rel_path, "deleted_subdir");
    }

    #[tokio::test]
    async fn test_gather_coalesce_events() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let file_path = base_dir.join("coalesce_test.txt");
        fs::write(&file_path, "initial content").unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();

        let mut plugin = GatherFilePlugin::new(&config);
        plugin.initial_scan_done = true;
        plugin.primed = true;

        // Send 4 Create/Modify events for the same file
        let (tx, rx) = mpsc::channel(100);
        tx.send(Ok(FileWatcherEvent::Create(file_path.clone()))).await.unwrap();
        tx.send(Ok(FileWatcherEvent::Create(file_path.clone()))).await.unwrap();
        tx.send(Ok(FileWatcherEvent::Create(file_path.clone()))).await.unwrap();
        tx.send(Ok(FileWatcherEvent::Create(file_path.clone()))).await.unwrap();
        plugin.rx = Some(rx);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        // All 4 watcher events should be coalesced into a single message
        assert_eq!(worklist.incoming.len(), 1);
        assert_eq!(worklist.incoming[0].rel_path, "coalesce_test.txt");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_gather_hardlink_detection() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let original_path = base_dir.join("original.txt");
        let link_path = base_dir.join("link.txt");

        fs::write(&original_path, "hardlink data content").unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();

        let mut plugin = GatherFilePlugin::new(&config);

        // 1. Process original file to populate inode_map
        let msg_orig = plugin.make_message(&original_path, &base_dir).unwrap();
        assert_eq!(msg_orig.rel_path, "original.txt");
        assert!(msg_orig.file_operation.get("hlink").is_none());

        // 2. Create hardlink to original file
        fs::hard_link(&original_path, &link_path).unwrap();

        // 3. Process hardlink file
        let msg_link = plugin.make_message(&link_path, &base_dir).unwrap();
        assert_eq!(msg_link.rel_path, "link.txt");
        assert_eq!(msg_link.file_operation.get("hlink"), Some(&"original.txt".to_string()));
    }

    #[tokio::test]
    async fn test_gather_rename_event_handling() {
        let dir = tempdir().unwrap();
        let base_dir = dir.path().to_path_buf();
        let src_path = base_dir.join("src_file.txt");
        let dst_path = base_dir.join("dst_file.txt");
        fs::write(&dst_path, "renamed content").unwrap();

        let mut config = Config::default();
        config.directory = base_dir.clone();

        let mut plugin = GatherFilePlugin::new(&config);
        plugin.initial_scan_done = true;
        plugin.primed = true;

        let (tx, rx) = mpsc::channel(100);
        tx.send(Ok(FileWatcherEvent::Move {
            src: src_path.clone(),
            dst: dst_path.clone(),
        }))
        .await
        .unwrap();
        plugin.rx = Some(rx);

        let mut worklist = Worklist::new();
        plugin.gather(&mut worklist).await.unwrap();

        assert_eq!(worklist.incoming.len(), 1);
        let msg = &worklist.incoming[0];
        assert_eq!(msg.rel_path, "dst_file.txt");
        assert_eq!(msg.file_operation.get("rename"), Some(&"src_file.txt".to_string()));
    }
}
