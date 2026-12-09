//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::{Flow, Worklist, BaseFlow};
use crate::Config;
use crate::message::Message;
use crate::moth::{Moth, MothFactory};
use crate::utils::redact_url;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct MothConsumer {
    pub moth: Box<dyn Moth>,
    pub broker: crate::broker::Broker,
    pub subscription_idx: usize,
}

pub struct MothPublisher {
    pub options: serde_json::Value,
    pub moth: Box<dyn Moth>,
    pub broker: crate::broker::Broker,
    pub exchanges: Vec<String>,
}

impl MothConsumer {
    pub async fn reconnect(&mut self, config: &Config) -> anyhow::Result<()> {
        log::warn!("Reconnecting consumer to broker: {}", self.broker.redacted());
        let _ = self.moth.close().await;
        
        self.moth = MothFactory::new(&self.broker, true).await?;
        
        let sub = &config.subscriptions[self.subscription_idx];
        self.moth.set_consume_options(&sub.queue.name, config.no, config.prefetch as u16, sub.queue.expire);

        let topics: Vec<String> = sub.bindings.iter().map(|b| b.topic.clone()).collect();
        let exchange = sub.bindings.first().and_then(|b| b.exchange.as_deref()).unwrap_or("xpublic");
        
        self.moth.subscribe(&topics, exchange, &sub.queue.name).await?;
        self.moth.start_consume().await?;
        
        Ok(())
    }
}

impl MothPublisher {
    pub async fn reconnect(&mut self) -> anyhow::Result<()> {
        log::warn!("Reconnecting publisher to broker: {}", self.broker.redacted());
        let _ = self.moth.close().await;
        self.moth = MothFactory::new(&self.broker, false).await?;
        Ok(())
    }
}

pub struct SubscribeFlow {
    pub base: BaseFlow,
    pub consumers: Vec<Arc<Mutex<MothConsumer>>>,
    pub publishers: Vec<Arc<Mutex<MothPublisher>>>,
    pub declaration_moths: Vec<Arc<Mutex<Box<dyn Moth>>>>,
}

impl SubscribeFlow {
    pub fn new(config: Config) -> Self {
        Self {
            base: BaseFlow::new(config),
            consumers: Vec::new(),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        }
    }

    pub async fn drain_prefetched(&self, worklist: &mut Worklist) -> anyhow::Result<usize> {
        let mut total_drained = 0;
        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            if consumer.moth.is_closed() {
                continue;
            }
            while let Ok(Some(mut msg)) = consumer.moth.consume_now().await {
                msg.delete_on_post.insert("_consumer_idx".to_string(), consumer.subscription_idx.to_string());
                worklist.incoming.push(msg);
                total_drained += 1;
            }
        }
        if total_drained > 0 {
            log::info!("FLUSH: drained {} prefetched messages from local memory buffer.", total_drained);
            worklist.gathered_from_mq += total_drained;
        }
        Ok(total_drained)
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.connect_full(true, true).await
    }

    pub async fn connect_full(&mut self, declare: bool, consume: bool) -> anyhow::Result<()> {
        if declare {
            self.connect_exchanges().await?;
        }
        
        if declare || consume {
            let subscriptions_count = self.base.config.subscriptions.len();
            for idx in 0..subscriptions_count {
                self.connect_subscription_full(idx, declare, consume).await?;
            }
        }

        // Always connect publishers if consuming or explicitly requested
        if consume {
            let publishers_config = self.base.config.publishers.clone();
            for (idx, p_cfg) in publishers_config.into_iter().enumerate() {
                let cred = p_cfg.broker.as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Publisher missing broker credentials"))?;
                
                let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
                broker.user = Some(cred.url.username().to_string());
                broker.password = cred.url.password().map(String::from);

                log::info!("Connecting publisher to broker: {}", broker.redacted());
                let moth = MothFactory::new(&broker, false).await?;

                let mut options = serde_json::to_value(&self.base.config).unwrap_or(serde_json::json!({}));
                if let Some(obj) = options.as_object_mut() {
                    obj.insert("publisher_index".to_string(), serde_json::json!(idx));
                }

                self.publishers.push(Arc::new(Mutex::new(MothPublisher {
                    options,
                    moth,
                    broker,
                    exchanges: p_cfg.exchange.clone(),
                })));
            }
        }

        Ok(())
    }

    async fn connect_subscription_full(&mut self, idx: usize, declare: bool, consume: bool) -> anyhow::Result<()> {
        let sub = &self.base.config.subscriptions[idx];
        let cred = sub.broker.as_ref()
            .ok_or_else(|| anyhow::anyhow!("Subscription {} missing broker credentials", idx))?;
        
        let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
        broker.user = Some(cred.url.username().to_string());
        broker.password = cred.url.password().map(String::from);

        log::info!("Connecting to broker: {}", broker.redacted());
        
        let mut moth = MothFactory::new(&broker, true).await?;
        moth.set_consume_options(&sub.queue.name, self.base.config.no, self.base.config.prefetch as u16, sub.queue.expire);

        if declare {
            let topics: Vec<String> = sub.bindings.iter().map(|b| b.topic.clone()).collect();
            // In SR3, a subscription usually has one exchange in bindings, or we use a default
            let exchange = sub.bindings.first().and_then(|b| b.exchange.as_deref()).unwrap_or("xpublic");
            
            moth.subscribe(&topics, exchange, &sub.queue.name).await?;
        }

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
impl Flow for SubscribeFlow {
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

    fn last_post_time(&self) -> Arc<Mutex<std::time::Instant>> {
        self.base.last_post_time.clone()
    }

    async fn connect_exchanges(&mut self) -> anyhow::Result<()> {
        let publishers_config = self.base.config.publishers.clone();
        for p_cfg in publishers_config {
            if !p_cfg.exchange_declare {
                continue;
            }

            let cred = p_cfg.broker.as_ref()
                .ok_or_else(|| anyhow::anyhow!("Publisher missing broker credentials"))?;
            
            let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
            broker.user = Some(cred.url.username().to_string());
            broker.password = cred.url.password().map(String::from);

            log::info!("Connecting publisher to broker for exchange declaration: {}", broker.redacted());
            let mut moth = MothFactory::new(&broker, false).await?;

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
            let cred = sub.broker.as_ref()
                .ok_or_else(|| anyhow::anyhow!("Subscription {} missing broker credentials", idx))?;
            
            let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
            broker.user = Some(cred.url.username().to_string());
            broker.password = cred.url.password().map(String::from);

            let mut moth = MothFactory::new(&broker, true).await?;
            moth.set_consume_options(&sub.queue.name, self.base.config.no, self.base.config.prefetch as u16, sub.queue.expire);
            moth.declare_queue(&sub.queue.name).await?;
            self.declaration_moths.push(Arc::new(Mutex::new(moth)));
        }
        Ok(())
    }

    async fn declare_bindings(&mut self) -> anyhow::Result<()> {
        let subscriptions_count = self.base.config.subscriptions.len();
        for idx in 0..subscriptions_count {
            let sub = &self.base.config.subscriptions[idx];
            let cred = sub.broker.as_ref()
                .ok_or_else(|| anyhow::anyhow!("Subscription {} missing broker credentials", idx))?;
            
            let mut broker = crate::broker::Broker::parse(&cred.url.to_string())?;
            broker.user = Some(cred.url.username().to_string());
            broker.password = cred.url.password().map(String::from);

            let mut moth = MothFactory::new(&broker, true).await?;
            moth.set_consume_options(&sub.queue.name, self.base.config.no, self.base.config.prefetch as u16, sub.queue.expire);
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
        log::info!("Cleaning up broker resources for {}", self.base.config.configname.as_deref().unwrap_or("unknown"));
        
        let mut deleted_queues = std::collections::HashSet::new();
        let mut last_log_time = std::time::Instant::now() - std::time::Duration::from_secs(11);

        // Group queues by broker for standalone cleanup
        let mut broker_map = std::collections::HashMap::new();
        for sub in &self.base.config.subscriptions {
            if let Some(cred) = &sub.broker {
                broker_map.entry(cred.url.to_string()).or_insert_with(Vec::new).push(sub.queue.name.clone());
            }
        }

        // 1. Use established moths if available
        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            for sub in &self.base.config.subscriptions {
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
            log::info!("Connecting to broker for standalone queue deletion: {}", redact_url(&broker_url));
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
                            },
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
        let batch_size = self.config().batch as usize;
        let mut total_gathered = 0;

        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            
            if consumer.moth.is_closed() {
                let _ = consumer.reconnect(self.config()).await;
            }

            let mut count = 0;
            log::debug!("GATHER: starting to gather from consumer idx {}", consumer.subscription_idx);
            
            // 1. Drain pre-fetched messages non-blockingly
            while total_gathered < batch_size && count < (batch_size / self.consumers.len()).max(1) {
                match consumer.moth.consume_now().await {
                    Ok(Some(mut msg)) => {
                        log::debug!("GATHER: received message from consume_now");
                        msg.delete_on_post.insert("_consumer_idx".to_string(), consumer.subscription_idx.to_string());
                        msg.delete_on_post.insert("_gathered_from_mq".to_string(), "true".to_string());
                        worklist.incoming.push(msg);
                        count += 1;
                        total_gathered += 1;
                    }
                    _ => break,
                }
            }

            // 2. If no message was in buffer, wait with timeout for first message
            if count == 0 && total_gathered < batch_size {
                log::debug!("GATHER: waiting for message from moth.consume()...");
                match tokio::time::timeout(tokio::time::Duration::from_millis(500), consumer.moth.consume()).await {
                    Ok(Ok(Some(mut msg))) => {
                        log::debug!("GATHER: received message from consume");
                        msg.delete_on_post.insert("_consumer_idx".to_string(), consumer.subscription_idx.to_string());
                        msg.delete_on_post.insert("_gathered_from_mq".to_string(), "true".to_string());
                        worklist.incoming.push(msg);
                        count += 1;
                        total_gathered += 1;

                        // Drain additional pre-fetched messages
                        while total_gathered < batch_size && count < (batch_size / self.consumers.len()).max(1) {
                            match consumer.moth.consume_now().await {
                                Ok(Some(mut m)) => {
                                    m.delete_on_post.insert("_consumer_idx".to_string(), consumer.subscription_idx.to_string());
                                    m.delete_on_post.insert("_gathered_from_mq".to_string(), "true".to_string());
                                    worklist.incoming.push(m);
                                    count += 1;
                                    total_gathered += 1;
                                }
                                _ => break,
                            }
                        }
                    }
                    Ok(Ok(None)) => {
                        log::debug!("GATHER: received None");
                    }
                    Ok(Err(e)) => {
                        log::error!("GATHER: error from {}: {}. Reconnecting...", redact_url(&consumer.broker.url.to_string()), e);
                        let _ = consumer.reconnect(self.config()).await;
                    }
                    Err(_) => {
                        log::debug!("GATHER: timeout after 500ms");
                    }
                }
            }
        }

        if total_gathered > 0 {
            log::info!("GATHER: received {} messages.", total_gathered);
            worklist.gathered_from_mq += total_gathered;
        }

        Ok(())
    }

    async fn accept(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        self.base.accept(worklist).await
    }

    async fn work(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        self.base.work(worklist).await
    }

    async fn ack(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        for consumer_mutex in &self.consumers {
            let mut consumer = consumer_mutex.lock().await;
            let idx_str = consumer.subscription_idx.to_string();

            if consumer.moth.is_closed() {
                log::warn!("ACK: connection closed for consumer {}. Reconnecting...", consumer.subscription_idx);
                let _ = consumer.reconnect(self.config()).await;
                // Note: old delivery tags are invalid after reconnect.
            }

            for m in &mut worklist.ok {
                if m.delete_on_post.get("_consumer_idx") == Some(&idx_str) {
                    if let Some(ack_id) = &m.ack_id {
                        if !consumer.moth.is_closed() {
                            if let Err(e) = consumer.moth.ack(ack_id).await {
                                log::warn!("ACK: failed for {}: {}", ack_id, e);
                                if consumer.moth.is_closed() { break; }
                            }
                        }
                        m.ack_id=None;
                    }
                }
            }
            
            for m in &mut worklist.rejected {
                if m.delete_on_post.get("_consumer_idx") == Some(&idx_str) {
                    if let Some(ack_id) = &m.ack_id {
                        if !consumer.moth.is_closed() {
                            if let Err(e) = consumer.moth.ack(ack_id).await {
                                log::warn!("ACK (rejected): failed for {}: {}", ack_id, e);
                                if consumer.moth.is_closed() { break; }
                            }
                        }
                        m.ack_id=None;
                    }
                }
            }

            for m in &mut worklist.failed {
                if m.delete_on_post.get("_consumer_idx") == Some(&idx_str) {
                    if let Some(ack_id) = &m.ack_id {
                        if !consumer.moth.is_closed() {
                            if let Err(e) = consumer.moth.ack(ack_id).await {
                                log::warn!("ACK (failed): failed for {}: {}", ack_id, e);
                                if consumer.moth.is_closed() { break; }
                            }
                        }
                        m.ack_id=None;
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

        let mut flush_wl = Worklist::new();
        let _ = self.drain_prefetched(&mut flush_wl).await;
        if !flush_wl.incoming.is_empty() {
            log::info!("SHUTDOWN: flushing and processing {} prefetched messages before close...", flush_wl.incoming.len());
            let _ = self.filter(&mut flush_wl).await;
            let _ = self.accept(&mut flush_wl).await;
            let _ = self.work(&mut flush_wl).await;
            for cb_mutex in self.callbacks() {
                let cb = cb_mutex.lock().await;
                let _ = cb.after_work(&mut flush_wl).await;
            }
            let _ = self.post(&mut flush_wl).await;
            for cb_mutex in self.callbacks() {
                let cb = cb_mutex.lock().await;
                let _ = cb.after_post(&mut flush_wl).await;
            }
            let _ = self.ack(&mut flush_wl).await;
        }

        // Yield/sleep briefly to allow Lapin's channel TCP actor to flush all basic_ack frames to RabbitMQ before socket closure
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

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

impl MothPublisher {
    pub async fn publish_mut(&mut self, msg: &Message) -> anyhow::Result<()> {
        if self.moth.is_closed() {
            let _ = self.reconnect().await;
        }

        let exchanges = self.exchanges.clone();
        if exchanges.is_empty() {
            return Ok(());
        }

        let target_exchanges: Vec<&String> = if exchanges.len() == 1 {
            vec![&exchanges[0]]
        } else {
            let split_path = if let Some(p) = msg.delete_on_post.get("_post_rel_path") {
                p.clone()
            } else if !msg.rel_path.is_empty() {
                msg.rel_path.clone()
            } else if let Some(p) = msg.fields.get("retrievePath") {
                p.clone()
            } else if let (Some(dir), Some(file)) = (msg.delete_on_post.get("new_dir"), msg.delete_on_post.get("new_file")) {
                if dir.is_empty() || dir == "." {
                    file.clone()
                } else {
                    format!("{}/{}", dir, file)
                }
            } else {
                String::new()
            };

            let idx = if let Some(override_val) = msg.delete_on_post.get("exchangeSplitOverride") {
                override_val.parse::<usize>().unwrap_or(0) % exchanges.len()
            } else if !split_path.is_empty() {
                let mut crc = flate2::Crc::new();
                crc.update(split_path.as_bytes());
                (crc.sum() as usize) % exchanges.len()
            } else {
                0
            };
            vec![&exchanges[idx]]
        };

        let attempts = self.options.get("attempts")
            .and_then(|v| v.as_u64())
            .map(|v| v as u32)
            .unwrap_or(3)
            .max(1);

        for exchange in target_exchanges {
            let mut last_err = None;
            let mut published = false;

            for attempt in 1..=attempts {
                if self.moth.is_closed() {
                    let _ = self.reconnect().await;
                }

                match self.moth.publish(exchange, "", msg, &self.options).await {
                    Ok(_) => {
                        published = true;
                        break;
                    }
                    Err(e) => {
                        log::warn!("Publish attempt {}/{} failed for exchange {}: {}. Retrying reconnect...", attempt, attempts, exchange, e);
                        last_err = Some(e);
                        let _ = self.reconnect().await;
                        if attempt < attempts {
                            tokio::time::sleep(tokio::time::Duration::from_millis(250 * attempt as u64)).await;
                        }
                    }
                }
            }

            if !published {
                if let Some(e) = last_err {
                    return Err(e);
                }
            }
        }
        Ok(())
    }
}
