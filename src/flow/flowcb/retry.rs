//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::Worklist;
use crate::flow::flowcb::FlowCB;
use crate::message::Message;
use crate::Config;
use async_trait::async_trait;
use std::collections::{VecDeque, HashMap};
use std::sync::Mutex;
use std::path::PathBuf;

pub struct SimpleDiskQueue {
    path: PathBuf,
    queue: VecDeque<Message>,
}

impl SimpleDiskQueue {
    pub fn new(path: PathBuf) -> Self {
        let mut sq = Self { path, queue: VecDeque::new() };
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

    fn load(&mut self) {
        if let Ok(content) = std::fs::read_to_string(&self.path) {
            if let Ok(msgs) = serde_json::from_str::<Vec<Message>>(&content) {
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
}

impl RetryPlugin {
    pub fn new(config: &Config) -> Self {
        let retry_refilter = config.options.get("retry_refilter")
            .map(|v| v.to_lowercase() == "true")
            .unwrap_or(false);

        let config_part = config.configname.clone().unwrap_or_else(|| "unknown".to_string());
        
        let cache_dir = crate::config::paths::get_user_cache_dir(config.host_dir.as_deref())
            .join(&config.component)
            .join(config_part);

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
        }
    }

    fn get_retry_count(msg: &Message) -> u32 {
        msg.delete_on_post.get("_isRetry")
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
        let dl_p_len = self.pending_download_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
        let post_len = self.post_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
        let post_p_len = self.pending_post_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);

        (dl_len + dl_p_len + post_len + post_p_len) > 0
    }

    async fn on_start(&mut self) -> anyhow::Result<()> {
        let dl_path = self.cache_dir.join("work_retry.json");
        let dl_pending_path = self.cache_dir.join("work_retry_pending.json");
        let post_path = self.cache_dir.join("post_retry.json");
        let post_pending_path = self.cache_dir.join("post_retry_pending.json");

        *self.download_retry.lock().unwrap() = Some(SimpleDiskQueue::new(dl_path));
        *self.pending_download_retry.lock().unwrap() = Some(SimpleDiskQueue::new(dl_pending_path));
        *self.post_retry.lock().unwrap() = Some(SimpleDiskQueue::new(post_path));
        *self.pending_post_retry.lock().unwrap() = Some(SimpleDiskQueue::new(post_pending_path));
        
        crate::debug!("RetryPlugin on_start: initialized queues in {}", self.cache_dir.display());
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
            crate::info!("RetryPlugin housekeeping: rotated pending retries into active queue. dl={}, post={}", dl_rotated, post_rotated);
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
                crate::info!("RetryPlugin housekeeping: purged {} expired messages (retry_ttl={:.1}s)", purged, self.retry_ttl.as_secs_f64());
            }
        }

        Ok(())
    }

    async fn after_gather(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        if !self.retry_refilter {
            return Ok(());
        }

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

    async fn after_accept(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        if self.retry_refilter {
            return Ok(());
        }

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

            if qty == 0 {
                crate::info!("{} messages to process, too busy to retry", wl.incoming.len());
                return Ok(());
            }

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
                    crate::error!("gave up after {} retry rounds (expired={}): {}/{}", count, expired, m.base_url, m.rel_path);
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
                        crate::info!("RetryPlugin: dropping expired message from post retry queue (age {:.1}s > retry_ttl {:.1}s): {}/{}", age, self.retry_ttl.as_secs_f64(), m.base_url, m.rel_path);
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
                    crate::error!("gave up after {} retry rounds (expired={}): {}/{}", count, expired, m.base_url, m.rel_path);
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
        let dl_pending_len = self.pending_download_retry.lock().unwrap().as_ref().map(|q| q.len()).unwrap_or(0);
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

        // 2. before housekeeping, after_accept should NOT pull the pending message
        let mut wl2 = Worklist::new();
        plugin.after_accept(&mut wl2).await.unwrap();
        assert_eq!(wl2.incoming.len(), 0);

        // 3. run on_housekeeping -> rotates pending to active
        plugin.on_housekeeping().await.unwrap();

        // 4. now after_accept SHOULD pull the message from active queue
        plugin.after_accept(&mut wl2).await.unwrap();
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

        // after_accept should pull the message even with batch=1 when incoming is empty
        let mut wl2 = Worklist::new();
        plugin.after_accept(&mut wl2).await.unwrap();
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
        plugin.after_accept(&mut wl2).await.unwrap();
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
}
