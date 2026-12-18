//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::broker::Broker;
use crate::config::Config;
use crate::message::Message;
use crate::moth::{DisconnectedMoth, Moth, MothFactory};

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
}

impl MothPublisher {
    pub async fn connect(config: &Config, idx: usize, declare: bool) -> anyhow::Result<Self> {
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

        log::info!("Connecting publisher to broker: {}", broker.redacted());
        let (moth, declared) = match MothFactory::new(&broker, false).await {
            Ok(mut moth) => {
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
                (moth, !p_cfg.exchange_declare || (declare && all_ok))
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
        })
    }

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
}
