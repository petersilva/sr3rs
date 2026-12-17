//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::config::subscription::Subscription;
use crate::flow::{BaseFlow, Flow, Worklist};
use crate::message::Message;
use crate::moth::{DisconnectedMoth, Moth, MothFactory};
use crate::utils::redact_url;
use crate::Config;
use anyhow::Context;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Subscribe a moth to every exchange used by a subscription.  A single
/// subscription may carry bindings on more than one exchange (for example
/// multi_static_flow's cdnld_f21 uses xcsarra1 and xcsarra2), so bind each
/// exchange separately instead of assuming the first one applies to all topics.
async fn subscribe_all_bindings(moth: &mut Box<dyn Moth>, sub: &Subscription) -> anyhow::Result<()> {
    let mut by_exchange: Vec<(String, Vec<String>)> = Vec::new();
    for b in &sub.bindings {
        let exchange = b.exchange.clone().unwrap_or_else(|| "xpublic".to_string());
        match by_exchange.iter_mut().find(|(ex, _)| *ex == exchange) {
            Some((_, topics)) => topics.push(b.topic.clone()),
            None => by_exchange.push((exchange, vec![b.topic.clone()])),
        }
    }
    if by_exchange.is_empty() {
        moth.subscribe(&[], "xpublic", &sub.queue.name).await?;
    } else {
        for (exchange, topics) in by_exchange {
            moth.subscribe(&topics, &exchange, &sub.queue.name).await?;
        }
    }
    Ok(())
}

async fn reconnect_subscriber_moth(
    broker: &crate::broker::Broker,
    config: &Config,
    idx: usize,
) -> anyhow::Result<Box<dyn Moth>> {
    let sub = config
        .subscriptions
        .get(idx)
        .ok_or_else(|| anyhow::anyhow!("subscription index {} is out of range", idx))?;
    let mut fresh_moth = MothFactory::new(broker, true).await.context("connecting to broker")?;
    fresh_moth.set_consume_options(
        &sub.queue.name,
        config.moth_instance(),
        config.prefetch as u16,
        sub.queue.expire,
    );
    fresh_moth.set_queue_options(sub.queue.declare, sub.queue.bind);
    fresh_moth.set_message_count_in_flight_receive_max(sub.queue.message_count_in_flight_receive_max as u16);
    fresh_moth.set_mqtt_max_message_size(config.mqtt_max_message_size);

    if let Err(error) = subscribe_all_bindings(&mut fresh_moth, sub).await {
        let _ = fresh_moth.close().await;
        return Err(error).context("restoring subscription bindings");
    }
    if let Err(error) = fresh_moth.start_consume().await {
        let _ = fresh_moth.close().await;
        return Err(error).context("starting consumer");
    }

    Ok(fresh_moth)
}

pub struct MothConsumer {
    pub moth: Box<dyn Moth>,
    pub broker: crate::broker::Broker,
    pub subscription_idx: usize,
}

pub struct MothPublisher {
    pub options: serde_json::Value,
    pub moth: Box<dyn Moth>,
    pub broker: crate::broker::Broker,
    pub mqtt_max_message_size: u32,
    pub exchanges: Vec<String>,
    pub exchange_declare: bool,
    pub declared: bool,
}

impl MothConsumer {
    pub async fn reconnect(&mut self, config: &Config) -> anyhow::Result<()> {
        log::warn!("Reconnecting consumer to broker: {}", self.broker.redacted());
        let _ = self.moth.close().await;

        let mut fresh_moth = MothFactory::new(&self.broker, true).await?;
        let sub = &config.subscriptions[self.subscription_idx];
        fresh_moth.set_consume_options(
            &sub.queue.name,
            config.moth_instance(),
            config.prefetch as u16,
            sub.queue.expire,
        );
        fresh_moth.set_queue_options(sub.queue.declare, sub.queue.bind);
        fresh_moth.set_message_count_in_flight_receive_max(sub.queue.message_count_in_flight_receive_max as u16);
        fresh_moth.set_mqtt_max_message_size(config.mqtt_max_message_size);

        if let Err(error) = subscribe_all_bindings(&mut fresh_moth, sub).await {
            let _ = fresh_moth.close().await;
            return Err(error);
        }
        if let Err(error) = fresh_moth.start_consume().await {
            let _ = fresh_moth.close().await;
            return Err(error);
        }
        self.moth = fresh_moth;

        Ok(())
    }
}

impl MothPublisher {
    pub async fn reconnect(&mut self) -> anyhow::Result<()> {
        log::warn!("Reconnecting publisher to broker: {}", self.broker.redacted());
        let _ = self.moth.close().await;
        self.moth = MothFactory::new(&self.broker, false).await?;
        self.moth.set_mqtt_max_message_size(self.mqtt_max_message_size);
        if self.exchange_declare && !self.declared {
            let mut all_ok = true;
            for exchange in &self.exchanges {
                log::info!("Declaring publisher exchange: {}", exchange);
                if let Err(e) = self.moth.declare_exchange(exchange, "topic").await {
                    log::warn!("Failed to declare publisher exchange {}: {}", exchange, e);
                    all_ok = false;
                }
            }
            if all_ok {
                self.declared = true;
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum ConsumerCommand {
    Ack(String),
    Nack(String),
    Shutdown,
}

pub struct SubscribeFlow {
    pub base: BaseFlow,
    pub incoming_rx: Arc<Mutex<tokio::sync::mpsc::Receiver<Message>>>,
    pub incoming_tx: tokio::sync::mpsc::Sender<Message>,
    pub consumer_cmds: Arc<Mutex<Vec<tokio::sync::mpsc::Sender<ConsumerCommand>>>>,
    pub consumer_handles: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    pub publishers: Vec<Arc<Mutex<MothPublisher>>>,
    pub declaration_moths: Vec<Arc<Mutex<Box<dyn Moth>>>>,
}

impl SubscribeFlow {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        let (incoming_tx, incoming_rx) = tokio::sync::mpsc::channel(1000);
        Ok(Self {
            base: BaseFlow::new(config)?,
            incoming_rx: Arc::new(Mutex::new(incoming_rx)),
            incoming_tx,
            consumer_cmds: Arc::new(Mutex::new(Vec::new())),
            consumer_handles: Arc::new(Mutex::new(Vec::new())),
            publishers: Vec::new(),
            declaration_moths: Vec::new(),
        })
    }

    pub async fn drain_prefetched(&self, worklist: &mut Worklist) -> anyhow::Result<usize> {
        let mut rx = self.incoming_rx.lock().await;
        let mut total_drained = 0;
        while let Ok(msg) = rx.try_recv() {
            worklist.incoming.push(msg);
            total_drained += 1;
        }
        if total_drained > 0 {
            log::info!(
                "FLUSH: drained {} prefetched messages from local memory buffer.",
                total_drained
            );
            worklist.gathered_from_mq += total_drained;
        }
        Ok(total_drained)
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

        // Always connect publishers if consuming or explicitly requested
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
                    if let Err(e) = subscribe_all_bindings(&mut m, sub).await {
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
                if consume && setup_ok {
                    if let Err(e) = m.start_consume().await {
                        log::warn!(
                            "Initial start_consume on {} failed ({}); consumer will retry",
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
                    "Initial consumer connect to {} failed ({}); consumer will retry in background",
                    broker.redacted(),
                    e
                );
                Box::new(DisconnectedMoth)
            }
        };

        if consume {
            let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::channel::<ConsumerCommand>(500);
            let tx = self.incoming_tx.clone();
            let config_clone = self.base.config.clone();
            let broker_clone = broker.clone();
            let idx_str = idx.to_string();

            let handle = tokio::spawn(async move {
                let mut current_moth = moth;
                let mut backoff_secs = 1;
                let mut reconnect_attempt = 0u64;

                loop {
                    tokio::select! {
                        // 1. Check for commands from main flow (Acks, Nacks, Shutdown)
                        cmd = cmd_rx.recv() => {
                            match cmd {
                                Some(ConsumerCommand::Ack(ack_id)) => {
                                    if !current_moth.is_closed() {
                                        if let Err(e) = current_moth.ack(&ack_id).await {
                                            log::warn!("ACK: failed for consumer {} ack_id {}: {}", idx, ack_id, e);
                                        }
                                    }
                                    // Drain any other immediately available commands
                                    while let Ok(c) = cmd_rx.try_recv() {
                                        match c {
                                            ConsumerCommand::Ack(id) => {
                                                if !current_moth.is_closed() {
                                                    let _ = current_moth.ack(&id).await;
                                                }
                                            }
                                            ConsumerCommand::Nack(id) => {
                                                if !current_moth.is_closed() {
                                                    let _ = current_moth.nack(&id).await;
                                                }
                                            }
                                            ConsumerCommand::Shutdown => break,
                                        }
                                    }
                                }
                                Some(ConsumerCommand::Nack(ack_id)) => {
                                    if !current_moth.is_closed() {
                                        if let Err(e) = current_moth.nack(&ack_id).await {
                                            log::warn!("NACK: failed for consumer {} ack_id {}: {}", idx, ack_id, e);
                                        }
                                    }
                                }
                                Some(ConsumerCommand::Shutdown) | None => {
                                    log::debug!("Consumer {} shutting down background task.", idx);
                                    let _ = current_moth.close().await;
                                    break;
                                }
                            }
                        }

                        // 2. Consume messages from broker
                        msg_res = current_moth.consume() => {
                            match msg_res {
                                Ok(Some(mut msg)) => {
                                    backoff_secs = 1;
                                    reconnect_attempt = 0;
                                    msg.delete_on_post.insert("_consumer_idx".to_string(), idx_str.clone());
                                    msg.delete_on_post.insert("_gathered_from_mq".to_string(), "true".to_string());
                                    if tx.send(msg).await.is_err() {
                                        let _ = current_moth.close().await;
                                        break;
                                    }
                                }
                                Ok(None) => {
                                    reconnect_attempt += 1;
                                    let wait_secs = backoff_secs;
                                    log::warn!(
                                        "Consumer {} stream ended for {}. Reconnect attempt {} in {}s",
                                        idx,
                                        broker_clone.redacted(),
                                        reconnect_attempt,
                                        wait_secs
                                    );
                                    tokio::time::sleep(tokio::time::Duration::from_secs(wait_secs)).await;
                                    backoff_secs = (wait_secs * 2).min(30);

                                    log::info!(
                                        "Consumer {} reconnect attempt {}: connecting to {}",
                                        idx,
                                        reconnect_attempt,
                                        broker_clone.redacted()
                                    );
                                    match reconnect_subscriber_moth(&broker_clone, &config_clone, idx).await {
                                        Ok(fresh_moth) => {
                                            log::info!(
                                                "Consumer {} reconnect attempt {} succeeded for {}",
                                                idx,
                                                reconnect_attempt,
                                                broker_clone.redacted()
                                            );
                                            current_moth = fresh_moth;
                                            backoff_secs = 1;
                                            reconnect_attempt = 0;
                                        }
                                        Err(e) => {
                                            log::warn!(
                                                "Consumer {} reconnect attempt {} failed for {}: {:#}",
                                                idx,
                                                reconnect_attempt,
                                                broker_clone.redacted(),
                                                e
                                            );
                                        }
                                    }
                                }
                                Err(e) => {
                                    reconnect_attempt += 1;
                                    let wait_secs = backoff_secs;
                                    log::warn!(
                                        "Consumer {} consume failed from {}: {:#}. Reconnect attempt {} in {}s",
                                        idx,
                                        broker_clone.redacted(),
                                        e,
                                        reconnect_attempt,
                                        wait_secs
                                    );
                                    tokio::time::sleep(tokio::time::Duration::from_secs(wait_secs)).await;
                                    backoff_secs = (wait_secs * 2).min(30);

                                    log::info!(
                                        "Consumer {} reconnect attempt {}: connecting to {}",
                                        idx,
                                        reconnect_attempt,
                                        broker_clone.redacted()
                                    );
                                    match reconnect_subscriber_moth(&broker_clone, &config_clone, idx).await {
                                        Ok(fresh_moth) => {
                                            log::info!(
                                                "Consumer {} reconnect attempt {} succeeded for {}",
                                                idx,
                                                reconnect_attempt,
                                                broker_clone.redacted()
                                            );
                                            current_moth = fresh_moth;
                                            backoff_secs = 1;
                                            reconnect_attempt = 0;
                                        }
                                        Err(e) => {
                                            log::warn!(
                                                "Consumer {} reconnect attempt {} failed for {}: {:#}",
                                                idx,
                                                reconnect_attempt,
                                                broker_clone.redacted(),
                                                e
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            });

            let mut cmds = self.consumer_cmds.lock().await;
            if idx < cmds.len() {
                cmds[idx] = cmd_tx;
            } else {
                cmds.push(cmd_tx);
            }

            let mut handles = self.consumer_handles.lock().await;
            if idx < handles.len() {
                handles[idx] = handle;
            } else {
                handles.push(handle);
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

    fn run_destfn_script(&self, script: &str, msg: &mut Message) -> Option<String> {
        <crate::flow::BaseFlow as Flow>::run_destfn_script(&self.base, script, msg)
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
            // Group bindings by exchange: one subscription may span multiple
            // exchanges (e.g. multi_static_flow's cdnld_f21).
            let mut by_exchange: Vec<(String, Vec<String>)> = Vec::new();
            for b in &sub.bindings {
                let exchange = b.exchange.clone().unwrap_or_else(|| "xpublic".to_string());
                match by_exchange.iter_mut().find(|(ex, _)| *ex == exchange) {
                    Some((_, topics)) => topics.push(b.topic.clone()),
                    None => by_exchange.push((exchange, vec![b.topic.clone()])),
                }
            }
            for (exchange, topics) in by_exchange {
                for topic in &topics {
                    moth.bind_queue(&sub.queue.name, &exchange, topic).await?;
                }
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

        // 1. Try declaration moths
        for moth_mutex in &self.declaration_moths {
            let mut moth = moth_mutex.lock().await;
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
                    if let Ok(_) = moth.delete_queue(&sub.queue.name).await {
                        deleted_queues.insert(sub.queue.name.clone());
                    }
                }
            }
        }

        // 2. Standalone cleanup connections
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
        let batch_size = self.config().batch as usize;
        let mut rx = self.incoming_rx.lock().await;
        let mut total_gathered = 0;

        // 1. Drain pre-fetched messages non-blockingly
        while total_gathered < batch_size {
            match rx.try_recv() {
                Ok(msg) => {
                    worklist.incoming.push(msg);
                    total_gathered += 1;
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => break,
            }
        }

        // 2. If no message was in buffer, wait with timeout for first message
        if total_gathered == 0 && batch_size > 0 {
            if let Ok(Some(msg)) = tokio::time::timeout(tokio::time::Duration::from_millis(500), rx.recv()).await {
                worklist.incoming.push(msg);
                total_gathered += 1;

                // Drain additional pre-fetched messages
                while total_gathered < batch_size {
                    match rx.try_recv() {
                        Ok(m) => {
                            worklist.incoming.push(m);
                            total_gathered += 1;
                        }
                        Err(_) => break,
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
        let cmds = self.consumer_cmds.lock().await;

        for m in &mut worklist.ok {
            if let Some(idx_str) = m.delete_on_post.get("_consumer_idx") {
                if let Ok(idx) = idx_str.parse::<usize>() {
                    if let Some(ack_id) = m.ack_id.take() {
                        if let Some(cmd_tx) = cmds.get(idx) {
                            let _ = cmd_tx.send(ConsumerCommand::Ack(ack_id)).await;
                        }
                    }
                }
            }
        }

        for m in &mut worklist.rejected {
            if let Some(idx_str) = m.delete_on_post.get("_consumer_idx") {
                if let Ok(idx) = idx_str.parse::<usize>() {
                    if let Some(ack_id) = m.ack_id.take() {
                        if let Some(cmd_tx) = cmds.get(idx) {
                            let _ = cmd_tx.send(ConsumerCommand::Ack(ack_id)).await;
                        }
                    }
                }
            }
        }

        for m in &mut worklist.failed {
            if let Some(idx_str) = m.delete_on_post.get("_consumer_idx") {
                if let Ok(idx) = idx_str.parse::<usize>() {
                    if let Some(ack_id) = m.ack_id.take() {
                        if let Some(cmd_tx) = cmds.get(idx) {
                            let _ = cmd_tx.send(ConsumerCommand::Ack(ack_id)).await;
                        }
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
            log::info!(
                "SHUTDOWN: flushing and processing {} prefetched messages before close...",
                flush_wl.incoming.len()
            );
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

        let cmds = self.consumer_cmds.lock().await;
        for cmd_tx in cmds.iter() {
            let _ = cmd_tx.send(ConsumerCommand::Shutdown).await;
        }

        let mut handles = self.consumer_handles.lock().await;
        for handle in handles.drain(..) {
            let _ = handle.await;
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

        let attempts = self
            .options
            .get("attempts")
            .and_then(|v| v.as_u64())
            .map(|v| v as u32)
            .unwrap_or(3)
            .max(1);

        for exchange in target_exchanges {
            let mut last_err = None;
            let mut published = false;

            for attempt in 1..=attempts {
                if self.moth.is_closed() {
                    if let Err(e) = self.reconnect().await {
                        if attempts > 1 {
                            log::warn!(
                                "Publish attempt {}/{} failed to connect for exchange {}: {}. Retrying...",
                                attempt,
                                attempts,
                                exchange,
                                e
                            );
                        }
                        last_err = Some(e);
                        if attempt < attempts {
                            tokio::time::sleep(tokio::time::Duration::from_millis(250 * attempt as u64)).await;
                        }
                        continue;
                    }
                }

                match self.moth.publish(exchange, "", msg, &self.options).await {
                    Ok(_) => {
                        published = true;
                        break;
                    }
                    Err(e) => {
                        log::warn!(
                            "Publish attempt {}/{} failed for exchange {}: {}. Retrying reconnect...",
                            attempt,
                            attempts,
                            exchange,
                            e
                        );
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
