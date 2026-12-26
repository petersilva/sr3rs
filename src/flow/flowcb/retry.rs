//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::flowcb::FlowCB;
use crate::flow::Worklist;
use crate::message::Message;
use crate::Config;
use async_trait::async_trait;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Mutex;

pub struct SimpleDiskQueue {
    path: PathBuf,
    queue: VecDeque<Message>,
}

impl SimpleDiskQueue {
    pub fn new(path: PathBuf) -> Self {
        let mut sq = Self {
            path,
            queue: VecDeque::new(),
        };
        sq.load();
        sq
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn put(&mut self, msgs: &mut Vec<Message>) {
        self.queue.extend(msgs.drain(..));
        self.save();
    }

    pub fn put_ref(&mut self, msgs: &[Message]) {
        self.queue.extend(msgs.iter().cloned());
        self.save();
    }

    pub fn get(&mut self, qty: usize) -> Vec<Message> {
        let count = std::cmp::min(qty, self.queue.len());
        let mut res = Vec::with_capacity(count);
        for _ in 0..count {
            if let Some(m) = self.queue.pop_front() {
                res.push(m);
            }
        }
        self.save();
        res
    }

    pub fn retain<F>(&mut self, mut f: F) -> usize
    where
        F: FnMut(&Message) -> bool,
    {
        let initial_len = self.queue.len();
        self.queue.retain(|m| f(m));
        let removed = initial_len - self.queue.len();
        if removed > 0 {
            self.save();
        }
        removed
    }

    /// Decode the JSON text of a queue file.
    ///
    /// The file is a flat object, so serde hands the deferred keys to `fields`
    /// as well as `delete_on_post`; put the split back before anything can be
    /// published out of `fields`.
    fn decode(content: &str) -> Result<Vec<Message>, serde_json::Error> {
        let mut msgs: Vec<Message> = serde_json::from_str(content)?;
        for m in &mut msgs {
            m.restore_deferred_fields();
        }
        Ok(msgs)
    }

    fn load(&mut self) {
        if let Ok(content) = std::fs::read_to_string(&self.path) {
            if let Ok(msgs) = SimpleDiskQueue::decode(&content) {
                self.queue = msgs.into();
            }
        }
    }

    fn save(&self) {
        if let Some(p) = self.path.parent() {
            let _ = std::fs::create_dir_all(p);
        }
        // Write to temp file then rename for atomic write
        let tmp_path = self.path.with_extension("tmp");
        if let Ok(content) = serde_json::to_string_pretty(&self.queue) {
            if std::fs::write(&tmp_path, content).is_ok() {
                let _ = std::fs::rename(tmp_path, &self.path);
            }
        }
    }
}

/// Which of the two retry queues a queue file on disk belongs to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Slot {
    Active,
    Pending,
}

/// A parsed retry queue file name.
///
/// Grammar, see [`queue_filename`]:
///   `{kind}_retry_{owner}.json`
///   `{kind}_retry_{owner}_pending.json`
///   `{kind}_retry_{owner}[_pending]_adopt_{from}[_{n}].json`
struct QueueFile {
    /// `"post"` or `"work"`.
    kind: &'static str,
    /// Daemon instance number, `pid<N>` for an interactive run, or empty for
    /// the pre-instance file names (`post_retry.json`).
    owner: String,
    slot: Slot,
    /// An adoption staging file rather than somebody's live queue.
    staging: bool,
}

impl QueueFile {
    fn parse(name: &str) -> Option<QueueFile> {
        let stem = name.strip_suffix(".json")?;
        let (kind, rest) = if let Some(r) = stem.strip_prefix("post_retry") {
            ("post", r)
        } else if let Some(r) = stem.strip_prefix("work_retry") {
            ("work", r)
        } else {
            return None;
        };

        // Pre-instance names: `post_retry.json`, `post_retry_pending.json`.
        if rest.is_empty() {
            return Some(QueueFile {
                kind,
                owner: String::new(),
                slot: Slot::Active,
                staging: false,
            });
        }
        let body = rest.strip_prefix('_')?;
        if body == "pending" {
            return Some(QueueFile {
                kind,
                owner: String::new(),
                slot: Slot::Pending,
                staging: false,
            });
        }

        let (owner, qualifier) = match body.find('_') {
            Some(i) => (&body[..i], &body[i + 1..]),
            None => (body, ""),
        };
        if owner.is_empty() {
            return None;
        }
        let (slot, staging) = match qualifier {
            "" => (Slot::Active, false),
            "pending" => (Slot::Pending, false),
            q if q.starts_with("adopt_") => (Slot::Active, true),
            q if q.starts_with("pending_adopt_") => (Slot::Pending, true),
            _ => return None,
        };
        Some(QueueFile {
            kind,
            owner: owner.to_string(),
            slot,
            staging,
        })
    }
}

/// Build the file name of a retry queue.
///
/// `adopt` names the staging file an adoption claims a foreign queue into;
/// the counter only ever has to break a tie between two queue files that
/// would otherwise map onto the same staging name.
fn queue_filename(kind: &str, owner: &str, slot: Slot, adopt: Option<(&str, u32)>) -> String {
    let slot_tag = if slot == Slot::Pending { "pending" } else { "" };
    match adopt {
        None if slot_tag.is_empty() => format!("{}_retry_{}.json", kind, owner),
        None => format!("{}_retry_{}_{}.json", kind, owner, slot_tag),
        Some((from, 0)) if slot_tag.is_empty() => format!("{}_retry_{}_adopt_{}.json", kind, owner, from),
        Some((from, 0)) => format!("{}_retry_{}_{}_adopt_{}.json", kind, owner, slot_tag, from),
        Some((from, n)) if slot_tag.is_empty() => format!("{}_retry_{}_adopt_{}_{}.json", kind, owner, from, n),
        Some((from, n)) => format!("{}_retry_{}_{}_adopt_{}_{}.json", kind, owner, slot_tag, from, n),
    }
}

pub struct RetryPlugin {
    pub name: String,
    pub retry_refilter: bool,
    pub attempts: u32,
    pub retry_count_max: u32,
    pub retry_ttl: std::time::Duration,
    pub batch_size: usize,
    pub download_retry: Mutex<Option<SimpleDiskQueue>>,
    pub pending_download_retry: Mutex<Option<SimpleDiskQueue>>,
    pub post_retry: Mutex<Option<SimpleDiskQueue>>,
    pub pending_post_retry: Mutex<Option<SimpleDiskQueue>>,
    pub cache_dir: PathBuf,
    /// Identifies *this* run's queue files: a daemon instance number, or the
    /// pid for an ad-hoc/interactive run.
    queue_id: String,
    host_dir: Option<String>,
    group_path: String,
    component: String,
    configname: Option<String>,
}

impl RetryPlugin {
    pub fn new(config: &Config) -> Self {
        let retry_refilter = config
            .options
            .get("retry_refilter")
            .map(|v| v.to_lowercase() == "true")
            .unwrap_or(false);

        let config_part = config.configname.clone().unwrap_or_else(|| "unknown".to_string());

        let cache_dir = crate::config::paths::get_config_state_dir(
            config.host_dir.as_deref(),
            &config.group_path,
            &config.component,
            &config_part,
        );

        // A managed daemon instance keeps a stable queue name across restarts
        // (Python uses `post_retry_%03d`), so it picks its own leftovers back
        // up.  Anything else gets a pid-scoped name so that concurrent
        // interactive runs of the same config never share a queue file.
        let queue_id = match config.instance {
            Some(n) => format!("{:03}", n),
            None => format!("pid{}", std::process::id()),
        };

        Self {
            name: "retry".to_string(),
            retry_refilter,
            attempts: config.attempts,
            retry_count_max: config.retry_count_max,
            retry_ttl: config.retry_ttl,
            batch_size: config.batch as usize,
            download_retry: Mutex::new(None),
            pending_download_retry: Mutex::new(None),
            post_retry: Mutex::new(None),
            pending_post_retry: Mutex::new(None),
            cache_dir,
            queue_id,
            host_dir: config.host_dir.clone(),
            group_path: config.group_path.clone(),
            component: config.component.clone(),
            configname: config.configname.clone(),
        }
    }

    /// Where this run keeps one of its queues.
    fn path_for(&self, kind: &str, slot: Slot) -> PathBuf {
        self.cache_dir.join(queue_filename(kind, &self.queue_id, slot, None))
    }

    fn queue_for(&self, kind: &str, slot: Slot) -> &Mutex<Option<SimpleDiskQueue>> {
        match (kind, slot) {
            ("post", Slot::Pending) => &self.pending_post_retry,
            ("post", _) => &self.post_retry,
            ("work", Slot::Pending) => &self.pending_download_retry,
            _ => &self.download_retry,
        }
    }

    /// Where to claim a foreign queue file into. The name is unique to this
    /// run, so the rename is both the claim and the collision avoidance.
    fn claim_path(&self, kind: &str, slot: Slot, from: &str) -> Option<PathBuf> {
        for n in 0..64u32 {
            let p = self
                .cache_dir
                .join(queue_filename(kind, &self.queue_id, slot, Some((from, n))));
            if !p.exists() {
                return Some(p);
            }
        }
        None
    }

    /// Is the run that owns `owner`'s queue file still alive?
    fn owner_is_alive(&self, owner: &str) -> bool {
        if owner.is_empty() {
            // Pre-instance queue file: no owner to wait for.
            return false;
        }
        if let Some(pid) = owner.strip_prefix("pid").and_then(|p| p.parse::<i32>().ok()) {
            return crate::utils::is_process_running(pid);
        }
        if let Ok(instance) = owner.parse::<u32>() {
            let pid_file = crate::config::paths::find_grouped_pid_filename(
                self.host_dir.as_deref(),
                &self.group_path,
                &self.component,
                self.configname.as_deref(),
                instance,
            );
            if let Some(pf) = pid_file {
                if let Ok(s) = std::fs::read_to_string(&pf) {
                    if let Ok(pid) = s.trim().parse::<i32>() {
                        return crate::utils::is_process_running(pid);
                    }
                }
            }
            return false;
        }
        // Unrecognised owner: treat it as gone rather than strand the queue.
        false
    }

    /// Take over retry queues left on disk by runs that are no longer alive.
    ///
    /// Nothing is ever locked: a foreign queue is claimed by renaming it, so
    /// of two processes racing for the same file exactly one wins and the
    /// other simply skips it.  Files left behind by an older release (no
    /// instance suffix at all) have no owner and are always adopted.
    fn adopt_orphans(&self) {
        let entries = match std::fs::read_dir(&self.cache_dir) {
            Ok(rd) => rd,
            Err(_) => return,
        };
        // Snapshot first: claiming renames entries inside this directory.
        let candidates: Vec<(PathBuf, QueueFile)> = entries
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                QueueFile::parse(&name).map(|info| (e.path(), info))
            })
            .collect();

        let mut adopted = 0usize;
        for (path, info) in candidates {
            let mine = info.owner == self.queue_id;
            // My own live queues are loaded by SimpleDiskQueue::new() already.
            if mine && !info.staging {
                continue;
            }
            if !mine && self.owner_is_alive(&info.owner) {
                continue;
            }

            // The queues have to be open before anything is claimed, so a
            // claim can never be left behind without being merged.
            let mut guard = self.queue_for(info.kind, info.slot).lock().unwrap();
            let queue = match guard.as_mut() {
                Some(q) => q,
                None => continue,
            };

            let target = if mine {
                path.clone()
            } else {
                // Pre-instance files have no owner to attribute them to.
                let from = if info.owner.is_empty() { "old" } else { &info.owner };
                match self.claim_path(info.kind, info.slot, from) {
                    Some(p) => p,
                    None => continue,
                }
            };
            if target != path && std::fs::rename(&path, &target).is_err() {
                continue; // somebody else claimed it first
            }

            let content = std::fs::read_to_string(&target).unwrap_or_default();
            let msgs: Vec<Message> = if content.trim().is_empty() {
                Vec::new()
            } else {
                match SimpleDiskQueue::decode(&content) {
                    Ok(m) => m,
                    Err(e) => {
                        crate::warn!("RetryPlugin: dropping unparsable queue {}: {}", target.display(), e);
                        let _ = std::fs::remove_file(&target);
                        continue;
                    }
                }
            };
            if msgs.is_empty() {
                // Nothing to merge: drop the empty leftover instead of
                // creating an empty queue file of our own.
                let _ = std::fs::remove_file(&target);
                continue;
            }
            adopted += msgs.len();
            queue.put_ref(&msgs);
            let _ = std::fs::remove_file(&target);
        }

        if adopted > 0 {
            crate::info!("RetryPlugin: adopted {} message(s) left behind by a finished run", adopted);
        }
    }

    fn get_retry_count(msg: &Message) -> u32 {
        msg.delete_on_post
            .get("_isRetry")
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0)
    }

    fn increment_retry_count(msg: &mut Message) {
        let current = Self::get_retry_count(msg);
        msg.delete_on_post.insert("_isRetry".to_string(), (current + 1).to_string());
    }

    fn is_expired(&self, msg: &Message) -> bool {
        if !self.retry_ttl.is_zero() {
            let age_secs = (chrono::Utc::now() - msg.pub_time).num_seconds().max(0) as u64;
            let age_dur = std::time::Duration::from_secs(age_secs);
            age_dur > self.retry_ttl
        } else {
            false
        }
    }
}

#[async_trait]
impl FlowCB for RetryPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    fn has_pending_retries(&self) -> bool {
        let dl_len = self.download_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
        let dl_p_len = self
            .pending_download_retry
            .lock()
            .unwrap()
            .as_ref()
            .map(|q| q.len())
            .unwrap_or(0);
        let post_len = self.post_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
        let post_p_len = self.pending_post_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);

        (dl_len + dl_p_len + post_len + post_p_len) > 0
    }

    async fn on_start(&mut self) -> anyhow::Result<()> {
        let dl_path = self.path_for("work", Slot::Active);
        let dl_pending_path = self.path_for("work", Slot::Pending);
        let post_path = self.path_for("post", Slot::Active);
        let post_pending_path = self.path_for("post", Slot::Pending);

        *self.download_retry.lock().unwrap() = Some(SimpleDiskQueue::new(dl_path));
        *self.pending_download_retry.lock().unwrap() = Some(SimpleDiskQueue::new(dl_pending_path));
        *self.post_retry.lock().unwrap() = Some(SimpleDiskQueue::new(post_path));
        *self.pending_post_retry.lock().unwrap() = Some(SimpleDiskQueue::new(post_pending_path));

        // Collect whatever runs that are no longer alive left behind.
        self.adopt_orphans();

        crate::debug!(
            "RetryPlugin on_start: initialized queues {} in {}",
            self.queue_id,
            self.cache_dir.display()
        );
        Ok(())
    }

    async fn on_stop(&mut self) -> anyhow::Result<()> {
        *self.download_retry.lock().unwrap() = None;
        *self.pending_download_retry.lock().unwrap() = None;
        *self.post_retry.lock().unwrap() = None;
        *self.pending_post_retry.lock().unwrap() = None;
        Ok(())
    }

    async fn on_housekeeping(&self) -> anyhow::Result<()> {
        let mut dl_rotated = 0;
        let mut post_rotated = 0;

        // Sweep up queues whose owner is gone, so a killed run does not leave
        // its messages on disk until the next invocation of this config.
        self.adopt_orphans();

        // Rotate pending download retry queue to active download retry queue
        {
            let mut pending_guard = self.pending_download_retry.lock().unwrap();
            let mut active_guard = self.download_retry.lock().unwrap();
            if let (Some(pending), Some(active)) = (pending_guard.as_mut(), active_guard.as_mut()) {
                if pending.len() > 0 {
                    let msgs = pending.get(pending.len());
                    dl_rotated = msgs.len();
                    active.put_ref(&msgs);
                }
            }
        }

        // Rotate pending post retry queue to active post retry queue
        {
            let mut pending_guard = self.pending_post_retry.lock().unwrap();
            let mut active_guard = self.post_retry.lock().unwrap();
            if let (Some(pending), Some(active)) = (pending_guard.as_mut(), active_guard.as_mut()) {
                if pending.len() > 0 {
                    let msgs = pending.get(pending.len());
                    post_rotated = msgs.len();
                    active.put_ref(&msgs);
                }
            }
        }

        if dl_rotated > 0 || post_rotated > 0 {
            crate::info!(
                "RetryPlugin housekeeping: rotated pending retries into active queue. dl={}, post={}",
                dl_rotated,
                post_rotated
            );
        }

        // Purge expired messages from all queues
        if !self.retry_ttl.is_zero() {
            let mut purged = 0;
            if let Some(q) = self.download_retry.lock().unwrap().as_mut() {
                purged += q.retain(|m| !self.is_expired(m));
            }
            if let Some(q) = self.pending_download_retry.lock().unwrap().as_mut() {
                purged += q.retain(|m| !self.is_expired(m));
            }
            if let Some(q) = self.post_retry.lock().unwrap().as_mut() {
                purged += q.retain(|m| !self.is_expired(m));
            }
            if let Some(q) = self.pending_post_retry.lock().unwrap().as_mut() {
                purged += q.retain(|m| !self.is_expired(m));
            }
            if purged > 0 {
                crate::info!(
                    "RetryPlugin housekeeping: purged {} expired messages (retry_ttl={:.1}s)",
                    purged,
                    self.retry_ttl.as_secs_f64()
                );
            }
        }

        Ok(())
    }

    async fn after_gather(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        let mut dl_queue_guard = self.download_retry.lock().unwrap();
        if let Some(dl_queue) = dl_queue_guard.as_mut() {
            if dl_queue.len() == 0 {
                return Ok(());
            }

            let qty = if self.batch_size > 2 {
                (self.batch_size / 2).saturating_sub(wl.incoming.len())
            } else if wl.incoming.len() < self.batch_size {
                self.batch_size - wl.incoming.len()
            } else {
                0
            };

            if qty > 0 {
                let msgs = dl_queue.get(qty);
                if !msgs.is_empty() {
                    let mut valid_msgs = Vec::with_capacity(msgs.len());
                    for m in msgs {
                        if self.is_expired(&m) {
                            let age = (chrono::Utc::now() - m.pub_time).num_milliseconds() as f64 / 1000.0;
                            crate::info!("RetryPlugin: dropping expired message from download retry queue (age {:.1}s > retry_ttl {:.1}s): {}/{}", age, self.retry_ttl.as_secs_f64(), m.base_url, m.rel_path);
                        } else {
                            valid_msgs.push(m);
                        }
                    }
                    if !valid_msgs.is_empty() {
                        wl.incoming.extend(valid_msgs);
                    }
                }
            }
        }
        Ok(())
    }

    async fn after_accept(&self, _wl: &mut Worklist) -> anyhow::Result<()> {
        Ok(())
    }

    async fn after_work(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        // Messages in wl.failed go into pending_download_retry
        if !wl.failed.is_empty() {
            let failed = std::mem::take(&mut wl.failed);
            let mut to_retry = Vec::new();
            let mut gave_up = Vec::new();

            for mut m in failed {
                Self::increment_retry_count(&mut m);
                let count = Self::get_retry_count(&m);
                let expired = self.is_expired(&m);

                if (self.retry_count_max > 0 && count > self.retry_count_max) || expired {
                    crate::error!(
                        "gave up after {} retry rounds (expired={}): {}/{}",
                        count,
                        expired,
                        m.base_url,
                        m.rel_path
                    );
                    gave_up.push(m);
                } else {
                    to_retry.push(m);
                }
            }

            if !to_retry.is_empty() {
                let mut pending_guard = self.pending_download_retry.lock().unwrap();
                if let Some(pending) = pending_guard.as_mut() {
                    crate::debug!("putting {} messages into pending download retry queue", to_retry.len());
                    let mut disk_copies = to_retry.clone();
                    for m in &mut disk_copies {
                        m.ack_id = None;
                    }
                    pending.put_ref(&disk_copies);
                }
                // Once persisted, we move them to rejected so they get ACKed but not POSTed.
                // They are no longer in 'failed' for this cycle, because they are 'handled' by retry.
                wl.rejected.extend(to_retry);
            }

            // The ones we gave up on go back to wl.failed.
            wl.failed.extend(gave_up);
        }

        // Check if we can retry posting
        let mut post_queue_guard = self.post_retry.lock().unwrap();
        if let Some(post_queue) = post_queue_guard.as_mut() {
            if post_queue.len() == 0 {
                return Ok(());
            }

            let qty = if self.batch_size > 2 {
                (self.batch_size / 2).saturating_sub(wl.ok.len())
            } else if wl.ok.len() < self.batch_size {
                self.batch_size - wl.ok.len()
            } else {
                0
            };

            if qty == 0 {
                crate::info!("{} messages to process, too busy to retry posting", wl.ok.len());
                return Ok(());
            }

            let msgs = post_queue.get(qty);
            if !msgs.is_empty() {
                let mut valid_msgs = Vec::with_capacity(msgs.len());
                for m in msgs {
                    if self.is_expired(&m) {
                        let age = (chrono::Utc::now() - m.pub_time).num_milliseconds() as f64 / 1000.0;
                        crate::info!(
                            "RetryPlugin: dropping expired message from post retry queue (age {:.1}s > retry_ttl {:.1}s): {}/{}",
                            age,
                            self.retry_ttl.as_secs_f64(),
                            m.base_url,
                            m.rel_path
                        );
                    } else {
                        valid_msgs.push(m);
                    }
                }
                if !valid_msgs.is_empty() {
                    crate::debug!("loading from post retry: qty={} ... got: {}", qty, valid_msgs.len());
                    wl.ok.extend(valid_msgs);
                }
            }
        }
        Ok(())
    }

    async fn after_post(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        // Messages in wl.failed go into pending_post_retry
        if !wl.failed.is_empty() {
            let failed = std::mem::take(&mut wl.failed);
            let mut to_retry = Vec::new();
            let mut gave_up = Vec::new();

            for mut m in failed {
                Self::increment_retry_count(&mut m);
                let count = Self::get_retry_count(&m);
                let expired = self.is_expired(&m);

                if (self.retry_count_max > 0 && count > self.retry_count_max) || expired {
                    crate::error!(
                        "gave up after {} retry rounds (expired={}): {}/{}",
                        count,
                        expired,
                        m.base_url,
                        m.rel_path
                    );
                    gave_up.push(m);
                } else {
                    to_retry.push(m);
                }
            }

            if !to_retry.is_empty() {
                let mut pending_guard = self.pending_post_retry.lock().unwrap();
                if let Some(pending) = pending_guard.as_mut() {
                    let mut disk_copies = to_retry.clone();
                    for m in &mut disk_copies {
                        m.ack_id = None;
                    }
                    pending.put_ref(&disk_copies);
                }
                // For post failures, they are already "after_work", so moving to rejected is fine for ACKing.
                wl.rejected.extend(to_retry);
            }

            wl.failed.extend(gave_up);
        }
        Ok(())
    }

    fn metrics_report(&self) -> HashMap<String, String> {
        let mut m = HashMap::new();

        let dl_len = self.download_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
        let dl_pending_len = self
            .pending_download_retry
            .lock()
            .unwrap()
            .as_ref()
            .map(|q| q.len())
            .unwrap_or(0);
        let post_len = self.post_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
        let post_pending_len = self.pending_post_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);

        m.insert("msgs_in_download_retry".to_string(), (dl_len + dl_pending_len).to_string());
        m.insert("msgs_in_post_retry".to_string(), (post_len + post_pending_len).to_string());

        m
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flow::Worklist;

    #[tokio::test]
    async fn test_retry_plugin_housekeeping_deferral() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "subscribe".to_string();
        config.configname = Some("test_retry".to_string());
        config.retry_count_max = 5;

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();

        let mut wl = Worklist::new();
        let msg = Message::new("http://example.com", "file.txt");
        wl.failed.push(msg);

        // 1. after_work puts failed message into pending queue
        plugin.after_work(&mut wl).await.unwrap();
        assert_eq!(wl.rejected.len(), 1);
        assert_eq!(wl.failed.len(), 0);

        // 2. before housekeeping, after_gather should NOT pull the pending message
        let mut wl2 = Worklist::new();
        plugin.after_gather(&mut wl2).await.unwrap();
        assert_eq!(wl2.incoming.len(), 0);

        // 3. run on_housekeeping -> rotates pending to active
        plugin.on_housekeeping().await.unwrap();

        // 4. now after_gather SHOULD pull the message from active queue
        plugin.after_gather(&mut wl2).await.unwrap();
        assert_eq!(wl2.incoming.len(), 1);
        assert_eq!(wl2.incoming[0].rel_path, "file.txt");

        plugin.on_stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_retry_plugin_small_batch_size() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "shovel".to_string();
        config.configname = Some("test_small_batch".to_string());
        config.batch = 1; // small batch size (e.g. prefetch 1)
        config.retry_count_max = 5;

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();

        let mut wl = Worklist::new();
        let msg = Message::new("http://example.com", "file_small_batch.txt");
        wl.failed.push(msg);

        // after_work puts failed message into pending queue
        plugin.after_work(&mut wl).await.unwrap();
        assert_eq!(wl.rejected.len(), 1);
        assert_eq!(wl.failed.len(), 0);

        // Rotate pending to active via housekeeping
        plugin.on_housekeeping().await.unwrap();

        // after_gather should pull the message even with batch=1 when incoming is empty
        let mut wl2 = Worklist::new();
        plugin.after_gather(&mut wl2).await.unwrap();
        assert_eq!(wl2.incoming.len(), 1);
        assert_eq!(wl2.incoming[0].rel_path, "file_small_batch.txt");

        plugin.on_stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_retry_plugin_clears_ack_id_on_disk() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "shovel".to_string();
        config.configname = Some("test_ack_id".to_string());
        config.retry_count_max = 5;

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();

        let mut wl = Worklist::new();
        let mut msg = Message::new("http://example.com", "file_ack.txt");
        msg.ack_id = Some("conn_123:42".to_string());
        wl.failed.push(msg);

        // 1. after_work puts failed message into pending queue
        plugin.after_work(&mut wl).await.unwrap();
        // Original in rejected retains ack_id for initial ACK to RabbitMQ
        assert_eq!(wl.rejected.len(), 1);
        assert_eq!(wl.rejected[0].ack_id, Some("conn_123:42".to_string()));

        // 2. Rotate pending to active queue via housekeeping
        plugin.on_housekeeping().await.unwrap();

        // 3. Retried message loaded into incoming must have ack_id == None
        let mut wl2 = Worklist::new();
        plugin.after_gather(&mut wl2).await.unwrap();
        assert_eq!(wl2.incoming.len(), 1);
        assert_eq!(wl2.incoming[0].ack_id, None);

        plugin.on_stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_retry_ttl_from_expire_and_purging() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "shovel".to_string();
        config.configname = Some("test_retry_ttl".to_string());
        config.expire = Some(std::time::Duration::from_secs(10)); // 10 seconds expire
        config.finalize().unwrap();

        assert_eq!(config.retry_ttl, std::time::Duration::from_secs(10));

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();

        let mut wl = Worklist::new();
        let mut msg_expired = Message::new("http://example.com", "expired.txt");
        msg_expired.pub_time = chrono::Utc::now() - chrono::Duration::seconds(20); // 20s old > 10s TTL
        wl.failed.push(msg_expired);

        // after_work checks is_expired and drops it immediately
        plugin.after_work(&mut wl).await.unwrap();
        assert_eq!(wl.failed.len(), 1); // Gave up messages returned to failed
        assert_eq!(wl.rejected.len(), 0); // Not queued for retry

        plugin.on_stop().await.unwrap();
    }

    /// Where a plugin built from `config` keeps its queues.
    fn cache_dir_for(config: &Config) -> PathBuf {
        crate::config::paths::get_config_state_dir(
            config.host_dir.as_deref(),
            &config.group_path,
            &config.component,
            config.configname.as_deref().unwrap_or("unknown"),
        )
    }

    fn queue_file(path: &PathBuf, msgs: Vec<Message>) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, serde_json::to_string(&msgs).unwrap()).unwrap();
    }

    #[test]
    fn test_retry_queue_files_are_scoped_per_instance() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "post".to_string();
        config.configname = Some("test_scope".to_string());

        config.instance = Some(3);
        let daemon = RetryPlugin::new(&config);
        assert_eq!(
            daemon.path_for("post", Slot::Active).file_name().unwrap(),
            "post_retry_003.json"
        );
        assert_eq!(
            daemon.path_for("post", Slot::Pending).file_name().unwrap(),
            "post_retry_003_pending.json"
        );
        assert_eq!(
            daemon.path_for("work", Slot::Active).file_name().unwrap(),
            "work_retry_003.json"
        );

        config.instance = None;
        let interactive = RetryPlugin::new(&config);
        assert_eq!(
            interactive
                .path_for("post", Slot::Active)
                .file_name()
                .unwrap()
                .to_string_lossy(),
            format!("post_retry_pid{}.json", std::process::id())
        );
    }

    #[tokio::test]
    async fn test_retry_adopts_queue_left_by_a_finished_run() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "post".to_string();
        config.configname = Some("test_adopt".to_string());
        config.retry_count_max = 5;
        config.instance = Some(2);

        let cache_dir = cache_dir_for(&config);
        // Instance 1 ran before, died, and never came back.
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::write(cache_dir.join("post_test_adopt_01.pid"), "999999999").unwrap();
        queue_file(
            &cache_dir.join("post_retry_001.json"),
            vec![Message::new("http://example.com", "orphan.txt")],
        );
        // ... and so did a release that did not scope queue files yet.
        queue_file(
            &cache_dir.join("post_retry_pending.json"),
            vec![Message::new("http://example.com", "legacy.txt")],
        );
        // An empty leftover must not turn into an empty queue of our own.
        queue_file(&cache_dir.join("work_retry.json"), Vec::new());

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();
        assert!(!cache_dir.join("work_retry.json").exists());
        assert!(!cache_dir.join(format!("work_retry_{}.json", plugin.queue_id)).exists());
        // Rotate whatever landed in a pending queue into the active one.
        plugin.on_housekeeping().await.unwrap();

        let mut wl = Worklist::new();
        plugin.after_work(&mut wl).await.unwrap();
        let mut got: Vec<String> = wl.ok.iter().map(|m| m.rel_path.clone()).collect();
        got.sort();
        assert_eq!(got, vec!["legacy.txt".to_string(), "orphan.txt".to_string()]);

        // The dead owners' files are gone; only this run's queues remain.
        assert!(!cache_dir.join("post_retry_001.json").exists());
        assert!(!cache_dir.join("post_retry_pending.json").exists());

        plugin.on_stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_retry_does_not_touch_a_live_owners_queue() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "post".to_string();
        config.configname = Some("test_live".to_string());
        config.retry_count_max = 5;
        config.instance = Some(2);

        let cache_dir = cache_dir_for(&config);
        std::fs::create_dir_all(&cache_dir).unwrap();
        // Instance 1 is this very process, so its queue must stay untouched.
        std::fs::write(cache_dir.join("post_test_live_01.pid"), std::process::id().to_string()).unwrap();
        queue_file(
            &cache_dir.join("post_retry_001.json"),
            vec![Message::new("http://example.com", "live.txt")],
        );

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();

        let mut wl = Worklist::new();
        plugin.after_work(&mut wl).await.unwrap();
        assert_eq!(wl.ok.len(), 0);
        assert!(cache_dir.join("post_retry_001.json").exists());

        plugin.on_stop().await.unwrap();
    }

    #[test]
    fn test_retry_queue_file_names_round_trip() {
        for name in [
            "post_retry.json",
            "post_retry_pending.json",
            "post_retry_001.json",
            "post_retry_001_pending.json",
            "post_retry_pid4242.json",
            "post_retry_pid4242_pending.json",
            "post_retry_002_adopt_001.json",
            "post_retry_002_pending_adopt_old.json",
            "work_retry_007_adopt_001_3.json",
        ] {
            assert!(QueueFile::parse(name).is_some(), "should parse: {}", name);
        }
        assert!(QueueFile::parse("unrelated.json").is_none());
        assert!(QueueFile::parse("post_retry_001_bogus.json").is_none());
    }

    /// A message reloaded from a queue file must be the message that was
    /// queued: the deferred keys back in `delete_on_post`, and out of `fields`,
    /// which is what gets published on the retry attempt.
    #[test]
    fn test_queue_reload_restores_deferred_fields() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("post_retry_001.json");

        let mut m = Message::new("file:/var/data", "20200105/WXO-DD/c.txt");
        m.fields.insert("size".into(), "608".into());
        m.fields.insert("_post_rel_path".into(), "20200105/WXO-DD/c.txt".into());
        m.identity.insert("method".into(), "sha512".into());
        m.delete_on_post.insert("_dest_dir".into(), "20200105".into());
        m.delete_on_post.insert("_mirror".into(), "true".into());
        m.delete_on_post.insert("new_dir".into(), "20200105/WXO-DD".into());
        m.delete_on_post.insert("new_file".into(), "c.txt".into());
        m.delete_on_post
            .insert("_post_rel_path".into(), "20200105/WXO-DD/c.txt".into());
        m.delete_on_post.insert("_isRetry".into(), "1".into());

        queue_file(&path, vec![m.clone()]);
        let mut q = SimpleDiskQueue::new(path.clone());
        let got = q.get(1);

        assert_eq!(got.len(), 1);
        assert_eq!(got[0], m, "queue reload changed the message");
        assert!(!got[0].fields.contains_key("new_dir"), "deferred key published from fields");
        assert_eq!(RetryPlugin::get_retry_count(&got[0]), 1);
    }

    /// Adoption parses a foreign queue with the same decoder, so an orphaned
    /// message comes back with its deferred state where it belongs too.
    #[tokio::test]
    async fn test_adopted_queue_restores_deferred_fields() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::new();
        config.host_dir = Some(temp_dir.path().to_string_lossy().to_string());
        config.component = "post".to_string();
        config.configname = Some("test_adopt_fields".to_string());
        config.retry_count_max = 5;
        config.instance = Some(2);

        let mut m = Message::new("file:/var/data", "20200105/WXO-DD/c.txt");
        m.fields.insert("size".into(), "608".into());
        m.delete_on_post.insert("new_dir".into(), "20200105/WXO-DD".into());
        m.delete_on_post.insert("new_file".into(), "c.txt".into());
        m.delete_on_post.insert("_isRetry".into(), "2".into());

        let cache_dir = cache_dir_for(&config);
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::write(cache_dir.join("post_test_adopt_fields_01.pid"), "999999999").unwrap();
        queue_file(&cache_dir.join("post_retry_001.json"), vec![m.clone()]);

        let mut plugin = RetryPlugin::new(&config);
        plugin.on_start().await.unwrap();

        let mut wl = Worklist::new();
        plugin.after_work(&mut wl).await.unwrap();

        assert_eq!(wl.ok.len(), 1);
        assert_eq!(wl.ok[0], m, "adopted message changed");
        assert!(!wl.ok[0].fields.contains_key("new_dir"), "deferred key published from fields");
        assert_eq!(RetryPlugin::get_retry_count(&wl.ok[0]), 2);

        plugin.on_stop().await.unwrap();
    }
}
