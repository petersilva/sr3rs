//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::broker::Broker;
use crate::config::Config;
use crate::message::Message;
use crate::moth::{DisconnectedMoth, Moth, MothFactory};
use std::future::Future;
use std::time::Duration;

const PUBLISH_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(250);
const PUBLISH_RETRY_MAX_DELAY: Duration = Duration::from_secs(30);
const PUBLISH_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PUBLISH_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
const PUBLISH_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

async fn with_connection_timeout<T>(
    timeout: Duration,
    operation: &str,
    future: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    if timeout.is_zero() {
        future.await
    } else {
        tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| anyhow::anyhow!("{operation} timed out after {timeout:?}"))?
    }
}

/// A reconnecting publisher for one resolved publisher entry in a Config.
///
/// Kept independent of SubscribeFlow so posting-only callers can publish without
/// constructing any receive-side flow state.
pub struct MothPublisher {
    pub options: serde_json::Value,
    pub moth: Box<dyn Moth>,
    pub broker: Broker,
    pub mqtt_max_message_size: u32,
    pub exchanges: Vec<String>,
    pub exchange_declare: bool,
    pub declared: bool,
    publisher_confirms: bool,
    connection_timeout: Duration,
}

impl MothPublisher {
    pub async fn connect(config: &Config, idx: usize, declare: bool) -> anyhow::Result<Self> {
        Self::connect_inner(config, idx, declare, false).await
    }

    /// Connect a posting publisher that waits for broker confirmation before
    /// considering an advertisement successful.
    pub async fn connect_confirmed(config: &Config, idx: usize, declare: bool) -> anyhow::Result<Self> {
        Self::connect_inner(config, idx, declare, true).await
    }

    async fn connect_inner(config: &Config, idx: usize, declare: bool, publisher_confirms: bool) -> anyhow::Result<Self> {
        let p_cfg = config
            .publishers
            .get(idx)
            .ok_or_else(|| anyhow::anyhow!("publisher index {} is out of range", idx))?;
        let cred = p_cfg
            .broker
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Publisher missing broker credentials"))?;

        let mut broker = Broker::parse(&cred.url.to_string())?;
        broker.user = Some(cred.url.username().to_string());
        broker.password = cred.url.password().map(String::from);
        // Preserve the publisher's existing short startup/reconnect deadline,
        // while allowing a smaller configured timeout to shorten it.
        let connection_timeout = if config.timeout.is_zero() {
            PUBLISH_CONNECT_TIMEOUT
        } else {
            config.timeout.min(PUBLISH_CONNECT_TIMEOUT)
        };

        log::info!("Connecting publisher to broker: {}", broker.redacted());
        let initialize_publisher = async {
            let mut moth =
                MothFactory::new_with_publisher_confirms_and_timeout(&broker, false, publisher_confirms, connection_timeout)
                    .await?;
            moth.set_mqtt_max_message_size(config.mqtt_max_message_size);
            let mut all_ok = true;
            if declare && p_cfg.exchange_declare {
                for exchange in &p_cfg.exchange {
                    if let Err(e) = moth.declare_exchange(exchange, "topic").await {
                        log::warn!("Failed to declare publisher exchange {}: {}", exchange, e);
                        all_ok = false;
                    }
                }
            }
            Ok::<_, anyhow::Error>((moth, !p_cfg.exchange_declare || (declare && all_ok)))
        };
        let (moth, declared) =
            match with_connection_timeout(connection_timeout, "initial publisher setup", initialize_publisher).await {
                Ok(publisher) => publisher,
                Err(e) => {
                    log::warn!(
                        "Initial publisher connect to {} failed ({}); will reconnect on publish",
                        broker.redacted(),
                        e
                    );
                    (Box::new(DisconnectedMoth) as Box<dyn Moth>, false)
                }
            };

        let mut options = serde_json::to_value(config).unwrap_or(serde_json::json!({}));
        if let Some(obj) = options.as_object_mut() {
            obj.insert("publisher_index".to_string(), serde_json::json!(idx));
        }

        Ok(Self {
            options,
            moth,
            broker,
            mqtt_max_message_size: config.mqtt_max_message_size,
            exchanges: p_cfg.exchange.clone(),
            exchange_declare: p_cfg.exchange_declare,
            declared,
            publisher_confirms,
            connection_timeout,
        })
    }

    pub async fn reconnect(&mut self) -> anyhow::Result<()> {
        log::warn!("Reconnecting publisher to broker: {}", self.broker.redacted());
        let mut moth = with_connection_timeout(
            self.connection_timeout,
            &format!("publisher connection to {}", self.broker.redacted()),
            MothFactory::new_with_publisher_confirms_and_timeout(
                &self.broker,
                false,
                self.publisher_confirms,
                self.connection_timeout,
            ),
        )
        .await?;
        moth.set_mqtt_max_message_size(self.mqtt_max_message_size);
        let mut previous = std::mem::replace(&mut self.moth, moth);
        if tokio::time::timeout(PUBLISH_CLOSE_TIMEOUT, previous.close()).await.is_err() {
            log::warn!(
                "Timed out closing previous publisher connection to {}; dropping it after reconnect",
                self.broker.redacted()
            );
        }
        if self.exchange_declare && !self.declared {
            let mut all_ok = true;
            for exchange in &self.exchanges {
                log::info!("Declaring publisher exchange: {}", exchange);
                let declaration = with_connection_timeout(
                    self.connection_timeout,
                    &format!("declaring publisher exchange {exchange}"),
                    self.moth.declare_exchange(exchange, "topic"),
                )
                .await;
                match declaration {
                    Ok(()) => {}
                    Err(e) => {
                        log::warn!("Failed to declare publisher exchange {}: {}", exchange, e);
                        all_ok = false;
                    }
                }
            }
            if all_ok {
                self.declared = true;
            }
        }
        Ok(())
    }

    pub async fn publish_mut(&mut self, msg: &Message) -> anyhow::Result<()> {
        if self.moth.is_closed() {
            let _ = self.reconnect().await;
        }

        if self.exchanges.is_empty() {
            return Ok(());
        }

        let target_exchanges: Vec<String> = if self.exchanges.len() == 1 {
            vec![self.exchanges[0].clone()]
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
                override_val.parse::<usize>().unwrap_or(0) % self.exchanges.len()
            } else if !split_path.is_empty() {
                let mut crc = flate2::Crc::new();
                crc.update(split_path.as_bytes());
                (crc.sum() as usize) % self.exchanges.len()
            } else {
                0
            };
            vec![self.exchanges[idx].clone()]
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

                match self.moth.publish(&exchange, "", msg, &self.options).await {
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

    /// Keep a caller-owned post in memory until a publish succeeds.
    ///
    /// Interactive posts and the filesystem shim must not hand publish failures
    /// to the flow's disk retry queue: their caller is waiting for this event to
    /// finish. `publish_mut` still performs its normal short retry sequence;
    /// this loop backs it with an unbounded, capped exponential delay.
    pub async fn publish_until_success(&mut self, msg: &Message) {
        let mut retry_delay = PUBLISH_RETRY_INITIAL_DELAY;
        loop {
            let result = match tokio::time::timeout(PUBLISH_ATTEMPT_TIMEOUT, self.publish_mut(msg)).await {
                Ok(result) => result,
                Err(_) => {
                    self.discard_connection().await;
                    Err(anyhow::anyhow!(
                        "publish attempt timed out after {:?}",
                        PUBLISH_ATTEMPT_TIMEOUT
                    ))
                }
            };
            match result {
                Ok(()) => return,
                Err(error) => {
                    log::warn!(
                        "Publish to {} failed: {}; retrying in {:?}",
                        self.broker.redacted(),
                        error,
                        retry_delay
                    );
                    tokio::time::sleep(retry_delay).await;
                    retry_delay = retry_delay.saturating_mul(2).min(PUBLISH_RETRY_MAX_DELAY);
                }
            }
        }
    }

    async fn discard_connection(&mut self) {
        let mut moth = std::mem::replace(&mut self.moth, Box::new(DisconnectedMoth));
        let _ = tokio::time::timeout(PUBLISH_CLOSE_TIMEOUT, moth.close()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moth::Moth;
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct FailsThenSucceeds {
        attempts: Arc<AtomicUsize>,
        failures: usize,
    }

    #[async_trait]
    impl Moth for FailsThenSucceeds {
        fn set_consume_options(&mut self, _queue_name: &str, _instance: Option<u32>, _prefetch: u16, _expire: Option<f64>) {}

        async fn subscribe(&mut self, _topics: &[String], _exchange: &str, _queue_name: &str) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn start_consume(&mut self) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn consume(&mut self) -> anyhow::Result<Option<Message>> {
            unreachable!()
        }

        async fn consume_now(&mut self) -> anyhow::Result<Option<Message>> {
            unreachable!()
        }

        async fn ack(&mut self, _ack_id: &str) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn nack(&mut self, _ack_id: &str) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn publish(
            &mut self,
            _exchange: &str,
            _topic: &str,
            _msg: &Message,
            _options: &serde_json::Value,
        ) -> anyhow::Result<()> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if attempt <= self.failures {
                anyhow::bail!("simulated broker outage");
            }
            Ok(())
        }

        async fn declare_exchange(&mut self, _exchange: &str, _kind: &str) -> anyhow::Result<()> {
            Ok(())
        }

        async fn delete_queue(&mut self, _queue_name: &str) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn close(&mut self) -> anyhow::Result<()> {
            Ok(())
        }

        fn is_closed(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn publish_until_success_retries_after_the_normal_attempts_are_exhausted() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut publisher = MothPublisher {
            options: serde_json::json!({"attempts": 1}),
            moth: Box::new(FailsThenSucceeds {
                attempts: Arc::clone(&attempts),
                failures: 1,
            }),
            broker: Broker::parse("unsupported://localhost/").unwrap(),
            mqtt_max_message_size: 1024,
            exchanges: vec!["test".to_owned()],
            exchange_declare: false,
            declared: true,
            publisher_confirms: false,
            connection_timeout: Duration::from_secs(30),
        };
        let message = Message {
            base_url: "file://localhost/".to_owned(),
            rel_path: "file".to_owned(),
            pub_time: chrono::Utc::now(),
            fields: HashMap::new(),
            identity: HashMap::new(),
            file_operation: HashMap::new(),
            report: None,
            delete_on_post: HashMap::new(),
            ack_id: None,
        };

        publisher.publish_until_success(&message).await;

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
}
