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
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use std::time::{Duration, Instant};

const BLOCK_SUFFIX: &str = "§block_";
const MANIFEST_SUFFIX: &str = "§block_manifest§";
const LOCK_SUFFIX: &str = ".flufl_lock";
const LOCK_LIFETIME: Duration = Duration::from_secs(5 * 60);
const LOCK_TIMEOUT: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BlockManifestState {
    method: String,
    size: u64,
    #[serde(default)]
    manifest: BTreeMap<u64, BlockManifestEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    waiting: Option<BTreeMap<u64, BlockManifestEntry>>,
}

/// Cross-process lock using flufl.lock's claim-file/hard-link convention and
/// `.flufl_lock` sidecar name. Drop releases the shared link and claim file on
/// success and on error paths alike.
struct BlockFileLock {
    lock_path: PathBuf,
    claim_path: PathBuf,
}

impl BlockFileLock {
    async fn acquire(lock_path: PathBuf) -> anyhow::Result<Self> {
        let started = Instant::now();
        let separator = if cfg!(windows) { '^' } else { '|' };
        let hostname = hostname::get()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|_| "localhost".to_string());
        let claim_path = loop {
            let random: u32 = rand::thread_rng().gen();
            let candidate = PathBuf::from(format!(
                "{}{}{}{}{}{}{}",
                lock_path.display(),
                separator,
                hostname,
                separator,
                std::process::id(),
                separator,
                random
            ));
            match OpenOptions::new().write(true).create_new(true).open(&candidate) {
                Ok(mut claim) => {
                    if let Err(error) = write_claim(&mut claim, &candidate) {
                        drop(claim);
                        let _ = fs::remove_file(&candidate);
                        return Err(error);
                    }
                    break candidate;
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        };

        loop {
            match fs::hard_link(&claim_path, &lock_path) {
                Ok(()) => return Ok(Self { lock_path, claim_path }),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if lock_is_expired(&lock_path) {
                        if let Ok(owner_claim) = fs::read_to_string(&lock_path) {
                            if lock_claim_has_expected_shape(&owner_claim, separator) {
                                let _ = fs::remove_file(&lock_path);
                                let _ = fs::remove_file(owner_claim.trim());
                                continue;
                            }
                        }
                    }
                    if started.elapsed() >= LOCK_TIMEOUT {
                        let _ = fs::remove_file(&claim_path);
                        anyhow::bail!("timed out waiting for block lock {}", lock_path.display());
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => {
                    let _ = fs::remove_file(&claim_path);
                    return Err(error.into());
                }
            }
        }
    }
}

fn write_claim(file: &mut File, claim_path: &Path) -> anyhow::Result<()> {
    file.write_all(claim_path.to_string_lossy().as_bytes())?;
    file.flush()?;
    file.set_modified(SystemTime::now() + LOCK_LIFETIME)?;
    Ok(())
}

fn lock_is_expired(path: &Path) -> bool {
    fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .map(|expiration| SystemTime::now() > expiration)
        .unwrap_or(false)
}

fn lock_claim_has_expected_shape(claim: &str, separator: char) -> bool {
    let mut fields = claim.trim().rsplitn(4, separator);
    let random = fields.next().unwrap_or_default();
    let pid = fields.next().unwrap_or_default();
    let hostname = fields.next().unwrap_or_default();
    let lock_path = fields.next().unwrap_or_default();
    !random.is_empty()
        && random.parse::<u32>().is_ok()
        && !hostname.is_empty()
        && pid.parse::<u32>().is_ok()
        && !lock_path.is_empty()
}

impl Drop for BlockFileLock {
    fn drop(&mut self) {
        if fs::read_to_string(&self.lock_path).ok().as_deref() == Some(self.claim_path.to_string_lossy().as_ref()) {
            let _ = fs::remove_file(&self.lock_path);
        }
        let _ = fs::remove_file(&self.claim_path);
    }
}

pub struct BlockReassemblyPlugin {
    name: String,
    delete_manifest: bool,
    inflight_is_none: bool,
}

impl BlockReassemblyPlugin {
    pub fn new(config: &Config) -> Self {
        let delete_manifest = config
            .options
            .get("block_manifest_delete")
            .or_else(|| config.options.get("blockManifestDelete"))
            .map(|value| crate::config::is_true(value))
            .unwrap_or(false);
        let inflight_is_none = config
            .options
            .get("inflight")
            .or_else(|| config.options.get("lock"))
            .map(|value| matches!(value.to_ascii_lowercase().as_str(), "" | "none" | "off" | "false" | "0"))
            .unwrap_or(true);

        Self {
            name: "block_reassembly".to_string(),
            delete_manifest,
            inflight_is_none,
        }
    }

    async fn reassemble_message(&self, msg: &mut Message, blocks: &mut Blocks) -> anyhow::Result<bool> {
        let Some((original_rel_path, suffix_number)) = split_block_suffix(&msg.rel_path) else {
            return Ok(true);
        };
        let original_rel_path = original_rel_path.to_string();
        let Some(raw_number) = blocks.number else {
            anyhow::bail!("partitioned block message {} has no block number", msg.rel_path);
        };
        let number = if raw_number < 0 {
            anyhow::bail!("partitioned block number is negative: {}", raw_number);
        } else {
            raw_number as u64
        };
        if number != suffix_number {
            log::warn!(
                "block filename number {} differs from message number {}; using the message number",
                suffix_number,
                number
            );
        }
        if number != suffix_number {
            log::warn!(
                "block filename number {} differs from message number {}; using the message number",
                suffix_number,
                number
            );
        }

        let (offset, length) = blocks.range(number)?;
        let total_size = blocks.total_size()?;
        let new_dir = msg
            .delete_on_post
            .get("new_dir")
            .map(PathBuf::from)
            .ok_or_else(|| anyhow::anyhow!("block message {} has no new_dir", msg.rel_path))?;
        let part_file = msg
            .delete_on_post
            .get("new_file")
            .map(|file| new_dir.join(file))
            .ok_or_else(|| anyhow::anyhow!("block message {} has no new_file", msg.rel_path))?;
        let root_name = Path::new(&original_rel_path)
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("invalid original block path '{}'", original_rel_path))?;
        let root_file = new_dir.join(root_name);
        let manifest_file = append_suffix(&root_file, MANIFEST_SUFFIX);
        let root_lock_file = append_suffix(&root_file, LOCK_SUFFIX);
        let manifest_lock_file = append_suffix(&manifest_file, LOCK_SUFFIX);

        if let Some(parent) = root_file.parent() {
            fs::create_dir_all(parent)?;
        }

        // Keep the lock order stable: first the reassembled file, then its
        // manifest, just as the Python callback does.
        let _root_lock = BlockFileLock::acquire(root_lock_file).await?;
        let _manifest_lock = BlockFileLock::acquire(manifest_lock_file).await?;

        let mut state = read_manifest(&manifest_file).unwrap_or_else(|| BlockManifestState {
            method: "separate".to_string(),
            size: blocks.size,
            manifest: BTreeMap::new(),
            waiting: None,
        });

        if state.waiting.is_none() {
            state.waiting = Some(blocks.manifest.clone());
        }
        state.method = "separate".to_string();
        state.size = blocks.size;
        state.manifest.insert(
            number,
            blocks
                .manifest
                .get(&number)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("manifest is missing block {}", number))?,
        );
        if let Some(waiting) = &mut state.waiting {
            waiting.remove(&number);
        }

        let mut root = OpenOptions::new().create(true).read(true).write(true).open(&root_file)?;
        if root.metadata()?.len() > total_size {
            root.set_len(total_size)?;
        }
        root.seek(SeekFrom::Start(offset))?;

        let part = File::open(&part_file)?;
        let bytes_written = std::io::copy(&mut part.take(length), &mut root)?;
        if bytes_written != length {
            anyhow::bail!(
                "block {} at {} contains {} bytes; expected {}",
                number,
                part_file.display(),
                bytes_written,
                length
            );
        }
        root.flush()?;
        drop(root);
        fs::remove_file(&part_file)?;

        if state.waiting.as_ref().is_some_and(BTreeMap::is_empty) {
            msg.rel_path = original_rel_path.clone();
            let original_file = root_name.to_string_lossy().to_string();
            msg.delete_on_post.insert("new_file".to_string(), original_file.clone());
            msg.delete_on_post.insert("new_rel_path".to_string(), original_rel_path);
            msg.fields.insert("size".to_string(), total_size.to_string());

            blocks.method = "inplace".to_string();
            blocks.number = None;
            blocks.write_to_message(msg)?;

            if self.delete_manifest {
                match fs::remove_file(&manifest_file) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            } else {
                state.waiting = None;
                write_manifest(&manifest_file, &state)?;
            }
            log::info!("reassembled partitioned file {}", msg.rel_path);
            Ok(true)
        } else {
            write_manifest(&manifest_file, &state)?;
            let waiting_count = state.waiting.as_ref().map(BTreeMap::len).unwrap_or(0);
            msg.set_report(
                206,
                format!(
                    "file block subset {} received and written ok. waiting for {} more blocks.",
                    number, waiting_count
                ),
            );
            Ok(false)
        }
    }
}

fn split_block_suffix(rel_path: &str) -> Option<(&str, u64)> {
    let start = rel_path.find(BLOCK_SUFFIX)?;
    let suffix = rel_path[start + BLOCK_SUFFIX.len()..].strip_suffix("_§")?;
    let (number, _size) = suffix.split_once(',')?;
    Some((&rel_path[..start], number.parse().ok()?))
}

fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn read_manifest(path: &Path) -> Option<BlockManifestState> {
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn write_manifest(path: &Path, manifest: &BlockManifestState) -> anyhow::Result<()> {
    let mut file = OpenOptions::new().create(true).write(true).truncate(true).open(path)?;
    file.write_all(&serde_json::to_vec_pretty(manifest)?)?;
    file.flush()?;
    Ok(())
}

#[async_trait]
impl FlowCB for BlockReassemblyPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    async fn after_work(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        if !self.inflight_is_none {
            log::error!("partitioned file reassembly requires inflight None");
            return Ok(());
        }

        let mut reassembled = Vec::new();
        let mut pending = Vec::new();
        for mut msg in std::mem::take(&mut worklist.ok) {
            let blocks = match Blocks::from_message(&msg) {
                Ok(Some(blocks)) => blocks,
                Ok(None) => {
                    reassembled.push(msg);
                    continue;
                }
                Err(error) => {
                    log::error!("invalid blocks metadata for {}: {}", msg.rel_path, error);
                    msg.set_report(417, format!("invalid blocks metadata: {}", error));
                    worklist.rejected.push(msg);
                    continue;
                }
            };

            if !matches!(blocks.method.as_str(), "separate" | "partitioned") || !msg.rel_path.contains(BLOCK_SUFFIX) {
                reassembled.push(msg);
                continue;
            }

            let mut blocks = blocks;
            match self.reassemble_message(&mut msg, &mut blocks).await {
                Ok(true) => reassembled.push(msg),
                Ok(false) => worklist.rejected.push(msg),
                Err(error) => {
                    log::error!("block reassembly failed for {}: {}", msg.rel_path, error);
                    pending.push(msg);
                }
            }
        }

        worklist.ok = reassembled;
        worklist.failed.extend(pending);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn block_message(directory: &Path, number: u64, manifest: BTreeMap<u64, BlockManifestEntry>) -> Message {
        let filename = format!("sample.bin§block_{:04},4bytes_§", number);
        let mut msg = Message::new("http://localhost/", &filename);
        msg.delete_on_post
            .insert("new_dir".to_string(), directory.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), filename);
        msg.fields.insert("size".to_string(), manifest[&number].size.to_string());
        Blocks {
            method: "separate".to_string(),
            size: 4,
            number: Some(number as i64),
            manifest,
            count: None,
            remainder: None,
        }
        .write_to_message(&mut msg)
        .unwrap();
        msg
    }

    #[tokio::test]
    async fn reassembles_out_of_order_blocks_and_removes_temporary_files() {
        let dir = tempdir().unwrap();
        let manifest = BTreeMap::from([
            (0, BlockManifestEntry { size: 4, identity: None }),
            (1, BlockManifestEntry { size: 2, identity: None }),
        ]);
        let block_one_path = dir.path().join("sample.bin§block_0001,4bytes_§");
        fs::write(&block_one_path, b"ef").unwrap();

        let mut config = Config::default();
        config.options.insert("block_manifest_delete".to_string(), "on".to_string());
        let plugin = BlockReassemblyPlugin::new(&config);

        let mut worklist = Worklist::new();
        worklist.ok.push(block_message(dir.path(), 1, manifest.clone()));
        plugin.after_work(&mut worklist).await.unwrap();

        assert!(worklist.ok.is_empty());
        assert_eq!(worklist.rejected.len(), 1);
        assert_eq!(worklist.rejected[0].report.as_ref().map(|r| r.code), Some(206));
        assert!(!block_one_path.exists());

        let block_zero_path = dir.path().join("sample.bin§block_0000,4bytes_§");
        fs::write(&block_zero_path, b"abcd").unwrap();
        worklist.rejected.clear();
        worklist.ok.push(block_message(dir.path(), 0, manifest));
        plugin.after_work(&mut worklist).await.unwrap();

        assert!(worklist.rejected.is_empty());
        assert_eq!(worklist.ok.len(), 1);
        assert_eq!(worklist.ok[0].rel_path, "sample.bin");
        assert_eq!(
            worklist.ok[0].delete_on_post.get("new_file").map(String::as_str),
            Some("sample.bin")
        );
        assert_eq!(worklist.ok[0].fields.get("size").map(String::as_str), Some("6"));
        let blocks = Blocks::from_message(&worklist.ok[0]).unwrap().unwrap();
        assert_eq!(blocks.method, "inplace");
        assert_eq!(blocks.number, None);
        assert_eq!(fs::read(dir.path().join("sample.bin")).unwrap(), b"abcdef");
        let root_file = dir.path().join("sample.bin");
        let manifest_file = append_suffix(&root_file, MANIFEST_SUFFIX);
        assert!(!manifest_file.exists());
        assert!(!append_suffix(&root_file, LOCK_SUFFIX).exists());
        assert!(!append_suffix(&manifest_file, LOCK_SUFFIX).exists());
    }
}
