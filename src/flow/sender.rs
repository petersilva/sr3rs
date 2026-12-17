//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::{
    subscribe::{MothConsumer, MothPublisher},
    BaseFlow, Flow, Worklist,
};
use crate::message::Message;
use crate::moth::{DisconnectedMoth, Moth, MothFactory};
use crate::transfer::get_transfer;
use crate::utils::redact_url;
use crate::Config;
use async_trait::async_trait;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct SenderFlow {
    pub base: BaseFlow,
    pub consumers: Vec<Arc<Mutex<MothConsumer>>>,
    pub publishers: Vec<Arc<Mutex<MothPublisher>>>,
    pub declaration_moths: Vec<Arc<Mutex<Box<dyn crate::moth::Moth>>>>,
}

impl SenderFlow {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        Ok(Self {
            base: BaseFlow::new(config)?,
            consumers: Vec::new(),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        })
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.connect_full(true, true).await
    }

    pub async fn connect_full(&mut self, declare: bool, consume: bool) -> anyhow::Result<()> {
        if declare {
            if let Err(e) = self.connect_exchanges().await {
                if consume {
                    log::warn!("Initial exchange declaration deferred (broker unreachable): {}", e);
                } else {
                    return Err(e);
                }
            }
        }

        if declare || consume {
            let subscriptions_count = self.base.config.subscriptions.len();
            for idx in 0..subscriptions_count {
                self.connect_subscription_full(idx, declare, consume).await?;
            }
        }

        if consume {
            let publishers_config = self.base.config.publishers.clone();
            for (idx, p_cfg) in publishers_config.into_iter().enumerate() {
                let cred = p_cfg
                    .broker
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Publisher missing broker credentials"))?;

                let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
                broker.user = Some(cred.url.username().to_string());
                broker.password = cred.url.password().map(String::from);

                log::info!("Connecting publisher to broker: {}", broker.redacted());
                let (moth, declared) = match MothFactory::new(&broker, false).await {
                    Ok(mut m) => {
                        m.set_mqtt_max_message_size(self.base.config.mqtt_max_message_size);
                        let mut all_ok = true;
                        if declare && p_cfg.exchange_declare {
                            for exchange in &p_cfg.exchange {
                                if let Err(e) = m.declare_exchange(exchange, "topic").await {
                                    log::warn!("Failed to declare publisher exchange {}: {}", exchange, e);
                                    all_ok = false;
                                }
                            }
                        }
                        (m, !p_cfg.exchange_declare || (declare && all_ok))
                    }
                    Err(e) => {
                        log::warn!(
                            "Initial publisher connect to {} failed ({}); will reconnect on publish",
                            broker.redacted(),
                            e
                        );
                        (Box::new(DisconnectedMoth) as Box<dyn Moth>, false)
                    }
                };

                let mut options = serde_json::to_value(&self.base.config).unwrap_or(serde_json::json!({}));
                if let Some(obj) = options.as_object_mut() {
                    obj.insert("publisher_index".to_string(), serde_json::json!(idx));
                }

                self.publishers.push(Arc::new(Mutex::new(MothPublisher {
                    options,
                    moth,
                    broker,
                    mqtt_max_message_size: self.base.config.mqtt_max_message_size,
                    exchanges: p_cfg.exchange.clone(),
                    exchange_declare: p_cfg.exchange_declare,
                    declared,
                })));
            }
        }
        Ok(())
    }

    async fn connect_subscription_full(&mut self, idx: usize, declare: bool, consume: bool) -> anyhow::Result<()> {
        let sub = &self.base.config.subscriptions[idx];
        let cred = sub
            .broker
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Subscription {} missing broker credentials", idx))?;

        let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
        broker.user = Some(cred.url.username().to_string());
        broker.password = cred.url.password().map(String::from);

        log::info!("Connecting to broker: {}", broker.redacted());

        let moth: Box<dyn Moth> = match MothFactory::new(&broker, true).await {
            Ok(mut m) => {
                m.set_consume_options(
                    &sub.queue.name,
                    self.base.config.moth_instance(),
                    self.base.config.prefetch as u16,
                    sub.queue.expire,
                );
                m.set_queue_options(sub.queue.declare, sub.queue.bind);
                m.set_message_count_in_flight_receive_max(sub.queue.message_count_in_flight_receive_max as u16);
                m.set_mqtt_max_message_size(self.base.config.mqtt_max_message_size);
                let mut setup_ok = true;
                if declare {
                    let topics: Vec<String> = sub.bindings.iter().map(|b| b.topic.clone()).collect();
                    let exchange = sub.bindings.first().and_then(|b| b.exchange.as_deref()).unwrap_or("xpublic");
                    if let Err(e) = m.subscribe(&topics, exchange, &sub.queue.name).await {
                        if !consume {
                            return Err(e);
                        }
                        log::warn!(
                            "Initial subscription binding to {} failed ({}); consumer will retry",
                            broker.redacted(),
                            e
                        );
                        setup_ok = false;
                    }
                }
                if setup_ok {
                    m
                } else {
                    let _ = m.close().await;
                    Box::new(DisconnectedMoth)
                }
            }
            Err(e) => {
                if !consume {
                    return Err(e);
                }
                log::warn!(
                    "Initial consumer connect to {} failed ({}); consumer will retry on gather",
                    broker.redacted(),
                    e
                );
                Box::new(DisconnectedMoth)
            }
        };

        if consume {
            let new_consumer = Arc::new(Mutex::new(MothConsumer {
                moth,
                broker,
                subscription_idx: idx,
            }));

            if idx < self.consumers.len() {
                self.consumers[idx] = new_consumer;
            } else {
                self.consumers.push(new_consumer);
            }
        } else {
            self.declaration_moths.push(Arc::new(Mutex::new(moth)));
        }
        Ok(())
    }
}

#[async_trait]
impl Flow for SenderFlow {
    fn config(&self) -> &Config {
        &self.base.config
    }

    fn logger(&self) -> Arc<Mutex<crate::flow::log::FlowLog>> {
        self.base.logger.clone()
    }

    fn metrics(&self) -> Arc<Mutex<crate::flow::metrics::Metrics>> {
        self.base.metrics.clone()
    }

    fn publishers(&self) -> Vec<Arc<Mutex<MothPublisher>>> {
        self.publishers.clone()
    }

    fn callbacks(&self) -> Vec<Arc<Mutex<dyn crate::flow::flowcb::FlowCB>>> {
        self.base.callbacks.clone()
    }

    fn run_destfn_script(&self, script: &str, msg: &mut Message) -> Option<String> {
        <BaseFlow as Flow>::run_destfn_script(&self.base, script, msg)
    }

    fn last_post_time(&self) -> Arc<Mutex<std::time::Instant>> {
        self.base.last_post_time.clone()
    }

    async fn connect_exchanges(&mut self) -> anyhow::Result<()> {
        let publishers_config = self.base.config.publishers.clone();
        for p_cfg in publishers_config {
            if !p_cfg.exchange_declare {
                continue;
            }

            let cred = p_cfg
                .broker
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Publisher missing broker credentials"))?;

            let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
            broker.user = Some(cred.url.username().to_string());
            broker.password = cred.url.password().map(String::from);

            log::info!(
                "Connecting publisher to broker for exchange declaration: {}",
                broker.redacted()
            );
            let mut moth = MothFactory::new(&broker, false).await?;
            moth.set_mqtt_max_message_size(self.base.config.mqtt_max_message_size);

            for exchange in &p_cfg.exchange {
                log::info!("Declaring publisher exchange: {}", exchange);
                moth.declare_exchange(exchange, "topic").await?;
            }
            self.declaration_moths.push(Arc::new(Mutex::new(moth)));
        }

        Ok(())
    }

    async fn declare_queues(&mut self) -> anyhow::Result<()> {
        let subscriptions_count = self.base.config.subscriptions.len();
        for idx in 0..subscriptions_count {
            let sub = &self.base.config.subscriptions[idx];
            if !sub.queue.declare {
                continue;
            }
            let cred = sub
                .broker
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Subscription {} missing broker credentials", idx))?;

            let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
            broker.user = Some(cred.url.username().to_string());
            broker.password = cred.url.password().map(String::from);

            let mut moth = MothFactory::new(&broker, true).await?;
            moth.set_consume_options(
                &sub.queue.name,
                self.base.config.moth_instance(),
                self.base.config.prefetch as u16,
                sub.queue.expire,
            );
            moth.set_queue_options(sub.queue.declare, sub.queue.bind);
            moth.set_message_count_in_flight_receive_max(sub.queue.message_count_in_flight_receive_max as u16);
            moth.set_mqtt_max_message_size(self.base.config.mqtt_max_message_size);
            moth.declare_queue(&sub.queue.name).await?;
            self.declaration_moths.push(Arc::new(Mutex::new(moth)));
        }
        Ok(())
    }

    async fn declare_bindings(&mut self) -> anyhow::Result<()> {
        let subscriptions_count = self.base.config.subscriptions.len();
        for idx in 0..subscriptions_count {
            let sub = &self.base.config.subscriptions[idx];
            if !sub.queue.bind {
                continue;
            }
            let cred = sub
                .broker
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Subscription {} missing broker credentials", idx))?;

            let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
            broker.user = Some(cred.url.username().to_string());
            broker.password = cred.url.password().map(String::from);

            let mut moth = MothFactory::new(&broker, true).await?;
            moth.set_consume_options(
                &sub.queue.name,
                self.base.config.moth_instance(),
                self.base.config.prefetch as u16,
                sub.queue.expire,
            );
            moth.set_queue_options(sub.queue.declare, sub.queue.bind);
            moth.set_message_count_in_flight_receive_max(sub.queue.message_count_in_flight_receive_max as u16);
            moth.set_mqtt_max_message_size(self.base.config.mqtt_max_message_size);
            let topics: Vec<String> = sub.bindings.iter().map(|b| b.topic.clone()).collect();
            let exchange = sub.bindings.first().and_then(|b| b.exchange.as_deref()).unwrap_or("xpublic");
            for topic in &topics {
                moth.bind_queue(&sub.queue.name, exchange, topic).await?;
            }
            self.declaration_moths.push(Arc::new(Mutex::new(moth)));
        }
        Ok(())
    }

    async fn connect_queues(&mut self) -> anyhow::Result<()> {
        self.declare_queues().await?;
        self.declare_bindings().await
    }

    async fn cleanup(&self) -> anyhow::Result<()> {
        log::info!(
            "Cleaning up broker resources for {}",
            self.base.config.configname.as_deref().unwrap_or("unknown")
        );

        let mut deleted_queues = std::collections::HashSet::new();
        let mut last_log_time = std::time::Instant::now() - std::time::Duration::from_secs(11);

        // Group queues by broker for standalone cleanup
        let mut broker_map = std::collections::HashMap::new();
        for sub in &self.base.config.subscriptions {
            if let Some(cred) = &sub.broker {
                broker_map
                    .entry(cred.url.to_string())
                    .or_insert_with(Vec::new)
                    .push(sub.queue.name.clone());
            }
        }

        // 1. Use established moths if available
        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            for sub in &self.base.config.subscriptions {
                if sub
                    .broker
                    .as_ref()
                    .map(|cred| matches!(cred.url.scheme(), "mqtt" | "mqtts"))
                    .unwrap_or(false)
                {
                    // MQTT sessions are client-id scoped. The standalone
                    // cleanup below purges every configured instance id.
                    continue;
                }
                if !deleted_queues.contains(&sub.queue.name) {
                    if last_log_time.elapsed().as_secs() >= 10 {
                        log::info!("Deleting queue: {}", sub.queue.name);
                        last_log_time = std::time::Instant::now();
                    }
                    if let Ok(_) = consumer.moth.delete_queue(&sub.queue.name).await {
                        deleted_queues.insert(sub.queue.name.clone());
                    }
                }
            }
        }

        // 2. Try declaration moths
        for moth_mutex in &self.declaration_moths {
            let mut moth = moth_mutex.lock().await;
            for sub in &self.base.config.subscriptions {
                if sub
                    .broker
                    .as_ref()
                    .map(|cred| matches!(cred.url.scheme(), "mqtt" | "mqtts"))
                    .unwrap_or(false)
                {
                    continue;
                }
                if !deleted_queues.contains(&sub.queue.name) {
                    if last_log_time.elapsed().as_secs() >= 10 {
                        log::info!("Deleting queue: {}", sub.queue.name);
                        last_log_time = std::time::Instant::now();
                    }
                    if let Ok(_) = moth.delete_queue(&sub.queue.name).await {
                        deleted_queues.insert(sub.queue.name.clone());
                    }
                }
            }
        }

        // 3. Standalone cleanup connections
        for (broker_url, queues) in broker_map {
            let broker = crate::broker::Broker::parse(&broker_url)?;
            if matches!(broker.url.scheme(), "mqtt" | "mqtts") {
                let mut unique_queues = std::collections::HashSet::new();
                for queue_name in queues {
                    if !unique_queues.insert(queue_name.clone()) {
                        continue;
                    }
                    if last_log_time.elapsed().as_secs() >= 10 {
                        log::info!(
                            "Purging MQTT subscriber sessions for queue {} ({} instances)",
                            queue_name,
                            self.base.config.instances.max(1)
                        );
                        last_log_time = std::time::Instant::now();
                    }
                    match MothFactory::purge_mqtt_sessions(&broker, &queue_name, self.base.config.instances).await {
                        Ok(()) => {
                            deleted_queues.insert(queue_name);
                        }
                        Err(e) => {
                            log::warn!("Failed to purge MQTT sessions for queue {}: {}", queue_name, e);
                        }
                    }
                }
                continue;
            }

            log::info!(
                "Connecting to broker for standalone queue deletion: {}",
                redact_url(&broker_url)
            );
            if let Ok(mut moth) = MothFactory::new(&broker, false).await {
                for q_name in queues {
                    if !deleted_queues.contains(&q_name) {
                        if last_log_time.elapsed().as_secs() >= 10 {
                            log::info!("Deleting queue: {}", q_name);
                            last_log_time = std::time::Instant::now();
                        }
                        match moth.delete_queue(&q_name).await {
                            Ok(_) => {
                                deleted_queues.insert(q_name);
                            }
                            Err(e) => log::warn!("Failed to delete queue {}: {}", q_name, e),
                        }
                    }
                }
                let _ = moth.close().await;
            }
        }

        for cb_mutex in self.callbacks() {
            let mut cb = cb_mutex.lock().await;
            if let Err(e) = cb.on_cleanup().await {
                log::warn!("Cleanup failed for plugin {}: {}", cb.name(), e);
            }
        }

        Ok(())
    }

    async fn gather(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        // Gathering from consumers if we are an amqp sender
        let batch_size = self.config().batch as usize;
        let mut total_gathered = 0;

        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;

            if consumer.moth.is_closed() {
                let _ = consumer.reconnect(self.config()).await;
            }

            let mut count = 0;
            while total_gathered < batch_size && count < (batch_size / self.consumers.len()).max(1) {
                match tokio::time::timeout(tokio::time::Duration::from_millis(500), consumer.moth.consume()).await {
                    Ok(Ok(Some(mut msg))) => {
                        msg.delete_on_post
                            .insert("_consumer_idx".to_string(), consumer.subscription_idx.to_string());
                        worklist.incoming.push(msg);
                        count += 1;
                        total_gathered += 1;
                    }
                    Ok(Ok(None)) => break,
                    Ok(Err(e)) => {
                        log::error!(
                            "GATHER: error from {}: {}. Reconnecting...",
                            redact_url(&consumer.broker.url.to_string()),
                            e
                        );
                        let _ = consumer.reconnect(self.config()).await;
                        break;
                    }
                    Err(_) => break, // Timeout
                }
            }
        }
        if total_gathered > 0 {
            worklist.gathered_from_mq += total_gathered;
            log::debug!(
                "SENDER GATHER: received {} messages across {} consumer(s)",
                total_gathered,
                self.consumers.len()
            );
        }
        Ok(())
    }

    async fn accept(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        self.base.accept(worklist).await
    }

    async fn work(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        let config = self.config();

        // Sender only sends if download is True (which is default for sender)
        if !config.download {
            for m in worklist.incoming.drain(..) {
                worklist.ok.push(m);
            }
            return Ok(());
        }

        let send_to = if let Some(st) = &config.send_to {
            st
        } else {
            anyhow::bail!("sendTo must be set for sender component");
        };

        let scheme = match url::Url::parse(send_to) {
            Ok(u) => u.scheme().to_string(),
            Err(_) => {
                anyhow::bail!("invalid sendTo URL: {}", send_to);
            }
        };

        if let Some(transfer) = get_transfer(&scheme, config) {
            for mut m in worklist.incoming.drain(..) {
                // Remote location: new_dir + new_file
                let remote_dir =
                    Path::new("/").join(m.delete_on_post.get("new_dir").cloned().unwrap_or_else(|| ".".to_string()));
                let remote_file_name = m
                    .delete_on_post
                    .get("new_file")
                    .cloned()
                    .unwrap_or_else(|| m.rel_path.clone());

                let remote_full_path = if remote_dir == Path::new(".") {
                    remote_file_name
                } else {
                    format!(
                        "{}/{}",
                        remote_dir.to_string_lossy().trim_end_matches('/'),
                        remote_file_name.trim_start_matches('/')
                    )
                };
                let mirror = m.delete_on_post.get("_mirror").map(|s| s == "true").unwrap_or(config.mirror);

                let resolve_remote_source = |src_name: &str| -> String {
                    if Path::new(src_name).components().count() == 1 {
                        format!("{}/{}", remote_dir.to_string_lossy().trim_end_matches('/'), src_name)
                    } else {
                        let clean = src_name.trim_start_matches('.').trim_start_matches('/');
                        format!("/{}", clean)
                    }
                };

                let set_outgoing_base_url = |m: &mut crate::message::Message| {
                    if let Some(post_url) = &config.post_base_url {
                        m.base_url = post_url.clone();
                    } else if let Some(send_to) = &config.send_to {
                        m.base_url = send_to.clone();
                    }
                };

                // 1. Directory creation
                if m.file_operation.contains_key("directory") && !m.file_operation.contains_key("remove") {
                    if !mirror {
                        crate::info!("WORK: skipping remote directory {} because mirror is off", remote_full_path);
                        m.set_report(202, format!("skipping mkdir {} (mirror off)", remote_full_path));
                        worklist.rejected.push(m);
                        continue;
                    }

                    crate::info!("WORK: remote directory creation requested for {}", remote_full_path);
                    match transfer.mkdir(&remote_full_path).await {
                        Ok(_) => {
                            m.fields.insert("size".to_string(), "0".to_string());
                            set_outgoing_base_url(&mut m);
                            worklist.ok.push(m);
                        }
                        Err(e) => {
                            crate::error!("WORK: failed to create remote directory {}: {}", remote_full_path, e);
                            worklist.failed.push(m);
                        }
                    }
                    continue;
                }

                // 2. Remove / Delete
                if m.file_operation.contains_key("remove") {
                    crate::info!("WORK: remote remove requested for {}", remote_full_path);
                    match transfer.remove(&remote_full_path).await {
                        Ok(_) => {
                            m.fields.insert("size".to_string(), "0".to_string());
                            set_outgoing_base_url(&mut m);
                            worklist.ok.push(m);
                        }
                        Err(e) => {
                            crate::error!("WORK: failed to remove remote file {}: {}", remote_full_path, e);
                            worklist.failed.push(m);
                        }
                    }
                    continue;
                }

                // 3. Rename
                if let Some(old_name) = m.file_operation.get("rename").or_else(|| m.file_operation.get("moved")) {
                    let old_remote_path = resolve_remote_source(old_name);
                    crate::info!(
                        "WORK: remote rename requested from {} to {}",
                        old_remote_path,
                        remote_full_path
                    );
                    match transfer.rename(&old_remote_path, &remote_full_path).await {
                        Ok(_) => {
                            m.fields.insert("size".to_string(), "0".to_string());
                            set_outgoing_base_url(&mut m);
                            worklist.ok.push(m);
                        }
                        Err(e) => {
                            crate::error!(
                                "WORK: failed to rename remote file from {} to {}: {}",
                                old_remote_path,
                                remote_full_path,
                                e
                            );
                            worklist.failed.push(m);
                        }
                    }
                    continue;
                }

                // 4. Symlink
                if let Some(target) = m.file_operation.get("link").or_else(|| m.file_operation.get("slink")) {
                    crate::info!("WORK: remote symlink requested target {} to {}", target, remote_full_path);
                    match transfer.symlink(target, &remote_full_path).await {
                        Ok(_) => {
                            set_outgoing_base_url(&mut m);
                            worklist.ok.push(m);
                        }
                        Err(e) => {
                            crate::error!(
                                "WORK: failed to symlink remote file target {} to {}: {}",
                                target,
                                remote_full_path,
                                e
                            );
                            worklist.failed.push(m);
                        }
                    }
                    continue;
                }

                // 5. Hardlink
                if let Some(target) = m.file_operation.get("hlink") {
                    let target_remote_path = resolve_remote_source(target);
                    crate::info!(
                        "WORK: remote hardlink requested target {} to {}",
                        target_remote_path,
                        remote_full_path
                    );
                    let mut hl_res = transfer.hardlink(&target_remote_path, &remote_full_path).await;
                    if hl_res.is_err() {
                        hl_res = transfer.hardlink(target, &remote_full_path).await;
                    }
                    match hl_res {
                        Ok(_) => {
                            set_outgoing_base_url(&mut m);
                            worklist.ok.push(m);
                            continue;
                        }
                        Err(e) => {
                            crate::warn!(
                                "WORK: hardlink remote file target {} to {} failed: {}. Falling back to file copy...",
                                target_remote_path,
                                remote_full_path,
                                e
                            );
                            // Fall through to regular file put upload
                        }
                    }
                }

                // 6. Regular file put upload (local file required). `directory`
                // describes the remote destination layout; source files come
                // from baseDir, as in Python's Sender.send(). Without baseDir,
                // Python treats relPath as rooted at `/`.
                let rel_path = m.rel_path.trim_start_matches('/');
                let local_file = if let Some(base_dir) = &config.base_dir {
                    let mut vars = config.options.clone();
                    for (key, value) in &m.fields {
                        vars.insert(key.clone(), value.clone());
                    }
                    if let Some(source) = m.fields.get("source") {
                        vars.insert("SOURCE".to_string(), source.clone());
                    }
                    let base_dir = crate::config::variable_expansion::expand_variables(&base_dir.to_string_lossy(), &vars);
                    std::path::PathBuf::from(base_dir).join(rel_path)
                } else {
                    std::path::Path::new("/").join(rel_path)
                };

                if !local_file.exists() && !std::fs::symlink_metadata(&local_file).is_ok() {
                    log::error!("WORK: local file does not exist: {}", local_file.display());
                    worklist.failed.push(m);
                    continue;
                }

                match transfer.put(&m, &local_file, &remote_full_path).await {
                    Ok(size) => {
                        log::info!("WORK: sent {} to {} ({} bytes)", local_file.display(), remote_full_path, size);
                        m.fields.insert("size".to_string(), size.to_string());
                        set_outgoing_base_url(&mut m);
                        worklist.ok.push(m);
                    }
                    Err(e) => {
                        log::error!("WORK: send failed for {}: {}", local_file.display(), e);
                        worklist.failed.push(m);
                    }
                }
            }
        } else {
            anyhow::bail!("unsupported protocol for sender: {}", scheme);
        }
        Ok(())
    }

    async fn ack(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            let idx_str = consumer.subscription_idx.to_string();

            if consumer.moth.is_closed() {
                log::warn!(
                    "ACK: connection closed for consumer {}. Reconnecting...",
                    consumer.subscription_idx
                );
                let _ = consumer.reconnect(self.config()).await;
            }

            for m in &mut worklist.ok {
                if m.delete_on_post.get("_consumer_idx") == Some(&idx_str) {
                    if let Some(ack_id) = &m.ack_id {
                        if !consumer.moth.is_closed() {
                            if let Err(e) = consumer.moth.ack(ack_id).await {
                                log::warn!("ACK: failed for {}: {}", ack_id, e);
                                if consumer.moth.is_closed() {
                                    break;
                                }
                            }
                        }
                        m.ack_id = None;
                    }
                }
            }

            for m in &mut worklist.rejected {
                if m.delete_on_post.get("_consumer_idx") == Some(&idx_str) {
                    if let Some(ack_id) = &m.ack_id {
                        if !consumer.moth.is_closed() {
                            if let Err(e) = consumer.moth.ack(ack_id).await {
                                log::warn!("ACK (rejected): failed for {}: {}", ack_id, e);
                                if consumer.moth.is_closed() {
                                    break;
                                }
                            }
                        }
                        m.ack_id = None;
                    }
                }
            }

            for m in &mut worklist.failed {
                if m.delete_on_post.get("_consumer_idx") == Some(&idx_str) {
                    if let Some(ack_id) = &m.ack_id {
                        if !consumer.moth.is_closed() {
                            if let Err(e) = consumer.moth.ack(ack_id).await {
                                log::warn!("ACK (failed): failed for {}: {}", ack_id, e);
                                if consumer.moth.is_closed() {
                                    break;
                                }
                            }
                        }
                        m.ack_id = None;
                    }
                }
            }
        }
        Ok(())
    }

    async fn housekeeping(&self) -> anyhow::Result<()> {
        self.base.housekeeping().await
    }

    async fn shutdown(&self) -> anyhow::Result<()> {
        for cb_mutex in self.callbacks() {
            let mut cb = cb_mutex.lock().await;
            let _ = cb.on_stop().await;
        }
        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            let _ = consumer.moth.close().await;
        }
        for pub_mutex in &self.publishers {
            let mut p = pub_mutex.lock().await;
            let _ = p.moth.close().await;
        }
        for moth_mutex in &self.declaration_moths {
            let mut moth = moth_mutex.lock().await;
            let _ = moth.close().await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flow::Worklist;
    use crate::Message;

    #[tokio::test]
    async fn test_sender_file_ops_without_local_file() {
        let temp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.component = "sender".to_string();
        config.directory = temp.path().to_path_buf();
        config.send_to = Some(format!("file://{}", temp.path().display()));

        let sender = SenderFlow {
            base: crate::flow::BaseFlow::new(config.clone()).unwrap(),
            consumers: Vec::new(),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        };

        let mut wl = Worklist::new();

        // 1. Remove operation (local file does not exist)
        let mut msg_rm = Message::new("file://example.com", "nonexistent.txt");
        msg_rm.file_operation.insert("remove".to_string(), "".to_string());
        wl.incoming.push(msg_rm);

        // 2. Rename operation (local file does not exist)
        let mut msg_ren = Message::new("file://example.com", "new_name.txt");
        msg_ren
            .file_operation
            .insert("rename".to_string(), "old_name.txt".to_string());
        wl.incoming.push(msg_ren);

        // 3. Symlink operation (local file does not exist)
        let mut msg_link = Message::new("file://example.com", "link.txt");
        msg_link.file_operation.insert("link".to_string(), "target.txt".to_string());
        wl.incoming.push(msg_link);

        sender.work(&mut wl).await.unwrap();

        assert_eq!(
            wl.ok.len(),
            3,
            "All file operation messages should succeed without needing local file"
        );
        assert_eq!(wl.failed.len(), 0);
    }

    #[tokio::test]
    async fn test_sender_skips_directory_event_when_mirror_is_off() {
        let temp = tempfile::tempdir().unwrap();
        let remote_directory = temp.path().join("remote").join("new-directory");

        let mut config = Config::default();
        config.component = "sender".to_string();
        config.download = true;
        config.mirror = false;
        config.send_to = Some(format!("file://{}", temp.path().display()));

        let sender = SenderFlow {
            base: crate::flow::BaseFlow::new(config).unwrap(),
            consumers: Vec::new(),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        };

        let mut msg = Message::new("file://example.com", "new-directory");
        msg.file_operation.insert("directory".to_string(), "".to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "false".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), remote_directory.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), String::new());

        let mut wl = Worklist::new();
        wl.incoming.push(msg);

        sender.work(&mut wl).await.unwrap();

        assert!(wl.ok.is_empty(), "a skipped mkdir must not be forwarded");
        assert!(wl.failed.is_empty());
        assert_eq!(wl.rejected.len(), 1);
        assert_eq!(wl.rejected[0].report.as_ref().unwrap().code, 202);
        assert!(!remote_directory.exists(), "mirror=off must not create the remote directory");
    }

    #[tokio::test]
    async fn test_sender_reads_local_file_from_base_dir_not_destination_directory() {
        let temp = tempfile::tempdir().unwrap();
        let local_base = temp.path().join("input");
        let local_file = local_base.join("nested/input.txt");
        std::fs::create_dir_all(local_file.parent().unwrap()).unwrap();
        std::fs::write(&local_file, "sender input").unwrap();

        let remote_base = temp.path().join("remote");
        let remote_dir = remote_base.join("published");
        let expected_remote_file = remote_dir.join("input.txt");

        let mut config = Config::default();
        config.component = "sender".to_string();
        config.download = true;
        config.base_dir = Some(local_base);
        // This is the remote output layout, not where the local source lives.
        config.directory = temp.path().join("not-the-input");
        config.send_to = Some(format!("file://{}", remote_base.display()));

        let sender = SenderFlow {
            base: crate::flow::BaseFlow::new(config).unwrap(),
            consumers: Vec::new(),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        };

        let mut msg = Message::new("http://source/", "nested/input.txt");
        msg.delete_on_post
            .insert("new_dir".to_string(), remote_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), "input.txt".to_string());
        let mut wl = Worklist::new();
        wl.incoming.push(msg);

        sender.work(&mut wl).await.unwrap();

        assert_eq!(wl.ok.len(), 1);
        assert!(wl.failed.is_empty());
        assert_eq!(std::fs::read_to_string(expected_remote_file).unwrap(), "sender input");
    }

    #[tokio::test]
    async fn test_sender_hardlink_sftp_ftp_skipped_and_propagated() {
        for scheme in ["sftp", "ftp"] {
            let mut config = Config::default();
            config.component = "sender".to_string();
            config.send_to = Some(format!("{}://example.com/remote/dir", scheme));

            let sender = SenderFlow {
                base: crate::flow::BaseFlow::new(config.clone()).unwrap(),
                consumers: Vec::new(),
                publishers: Vec::new(),
                declaration_moths: Vec::new(),
            };

            let mut wl = Worklist::new();
            let mut msg_hlink = Message::new("file://example.com", "hlink.txt");
            msg_hlink.file_operation.insert("hlink".to_string(), "orig.txt".to_string());
            msg_hlink.fields.insert("size".to_string(), "12345".to_string());
            wl.incoming.push(msg_hlink);

            sender.work(&mut wl).await.unwrap();

            assert_eq!(wl.ok.len(), 1, "Hardlink for {} should be placed in worklist.ok", scheme);
            assert_eq!(wl.failed.len(), 0);
            assert_eq!(wl.rejected.len(), 0);
            assert_eq!(
                wl.ok[0].fields.get("size"),
                Some(&"12345".to_string()),
                "Size header should be preserved"
            );
        }
    }

    #[tokio::test]
    async fn test_sender_rename_remote_source_no_leading_dot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let old_file = temp_dir.path().join("old_test.txt");
        let new_file = temp_dir.path().join("new_test.txt");
        std::fs::write(&old_file, "rename content").unwrap();

        let mut config = Config::default();
        config.component = "sender".to_string();
        config.download = true;
        config.send_to = Some(format!("file://{}", temp_dir.path().display()));

        let sender = SenderFlow {
            base: crate::flow::BaseFlow::new(config.clone()).unwrap(),
            consumers: Vec::new(),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        };

        let mut wl = Worklist::new();
        let mut msg_ren = Message::new("file://example.com", "new_test.txt");
        msg_ren
            .delete_on_post
            .insert("new_dir".to_string(), temp_dir.path().to_string_lossy().to_string());
        msg_ren
            .delete_on_post
            .insert("new_file".to_string(), "new_test.txt".to_string());
        msg_ren.file_operation.insert(
            "rename".to_string(),
            old_file.to_string_lossy().trim_start_matches('/').to_string(),
        );
        wl.incoming.push(msg_ren);

        sender.work(&mut wl).await.unwrap();

        assert_eq!(wl.ok.len(), 1, "Rename should succeed without leading dot path error");
        assert_eq!(wl.failed.len(), 0);
        assert!(!old_file.exists());
        assert!(new_file.exists());
    }
}
