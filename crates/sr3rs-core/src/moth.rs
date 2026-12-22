//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::broker::Broker;
use crate::message::Message;
use anyhow::Result;
use async_trait::async_trait;
use std::time::Duration;

pub const DEFAULT_MOTH_TIMEOUT: Duration = Duration::from_secs(300);

pub mod amqp091;
pub mod amqp1;
pub mod mqtt;
pub mod publisher;

#[async_trait]
pub trait Moth: Send + Sync {
    /// Set the maximum number of unacknowledged inbound MQTT messages and
    /// size the corresponding application buffers.
    fn set_message_count_in_flight_receive_max(&mut self, _maximum: u16) {}

    /// Set the maximum inbound MQTT packet size in bytes.
    fn set_mqtt_max_message_size(&mut self, _maximum: u32) {}

    /// Configure whether subscription setup should declare and/or bind its
    /// queue. Implementations assume the resource already exists when disabled.
    fn set_queue_options(&mut self, _declare: bool, _bind: bool) {}

    /// Initialize consumer settings
    fn set_consume_options(&mut self, queue_name: &str, instance: Option<u32>, prefetch: u16, expire: Option<f64>);

    /// Subscribe to topics (for consumers)
    async fn subscribe(&mut self, topics: &[String], exchange: &str, queue_name: &str) -> Result<()>;

    /// Start consuming messages
    async fn start_consume(&mut self) -> Result<()>;

    /// Get next message
    async fn consume(&mut self) -> Result<Option<Message>>;

    /// Try to get next message immediately from local prefetch buffer without waiting
    async fn consume_now(&mut self) -> Result<Option<Message>>;

    /// Acknowledge a message
    async fn ack(&mut self, ack_id: &str) -> Result<()>;

    /// Negative-acknowledge a message (requeue)
    async fn nack(&mut self, ack_id: &str) -> Result<()>;

    /// Publish a message
    async fn publish(&mut self, exchange: &str, topic: &str, msg: &Message, options: &serde_json::Value) -> Result<()>;

    /// Declare an exchange (optional, implementation-specific)
    async fn declare_exchange(&mut self, exchange: &str, kind: &str) -> Result<()>;

    /// Declare a queue
    async fn declare_queue(&mut self, queue_name: &str) -> Result<()> {
        let _ = queue_name;
        Ok(())
    }

    /// Bind a queue to an exchange and topic
    async fn bind_queue(&mut self, queue_name: &str, exchange: &str, topic: &str) -> Result<()> {
        let _ = queue_name;
        let _ = exchange;
        let _ = topic;
        Ok(())
    }

    /// Delete a queue
    async fn delete_queue(&mut self, queue_name: &str) -> Result<()>;

    /// Close connection
    async fn close(&mut self) -> Result<()>;

    /// Check if connection/channel is closed
    fn is_closed(&self) -> bool;
}

pub struct DisconnectedMoth;

#[async_trait]
impl Moth for DisconnectedMoth {
    fn set_consume_options(&mut self, _queue_name: &str, _instance: Option<u32>, _prefetch: u16, _expire: Option<f64>) {}

    async fn subscribe(&mut self, _topics: &[String], _exchange: &str, _queue_name: &str) -> Result<()> {
        Err(anyhow::anyhow!("Moth not connected"))
    }

    async fn start_consume(&mut self) -> Result<()> {
        Err(anyhow::anyhow!("Moth not connected"))
    }

    async fn consume(&mut self) -> Result<Option<Message>> {
        Err(anyhow::anyhow!("Moth not connected"))
    }

    async fn consume_now(&mut self) -> Result<Option<Message>> {
        Ok(None)
    }

    async fn ack(&mut self, _ack_id: &str) -> Result<()> {
        Ok(())
    }

    async fn nack(&mut self, _ack_id: &str) -> Result<()> {
        Ok(())
    }

    async fn publish(&mut self, _exchange: &str, _topic: &str, _msg: &Message, _options: &serde_json::Value) -> Result<()> {
        Err(anyhow::anyhow!("Moth not connected"))
    }

    async fn declare_exchange(&mut self, _exchange: &str, _kind: &str) -> Result<()> {
        Err(anyhow::anyhow!("Moth not connected"))
    }

    async fn delete_queue(&mut self, _queue_name: &str) -> Result<()> {
        Err(anyhow::anyhow!("Moth not connected"))
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn is_closed(&self) -> bool {
        true
    }
}

pub struct MothFactory;

impl MothFactory {
    pub async fn new(broker: &Broker, is_subscriber: bool) -> Result<Box<dyn Moth>> {
        Self::new_with_timeout(broker, is_subscriber, DEFAULT_MOTH_TIMEOUT).await
    }

    pub async fn new_with_timeout(broker: &Broker, is_subscriber: bool, timeout: Duration) -> Result<Box<dyn Moth>> {
        Self::new_with_publisher_confirms_and_timeout(broker, is_subscriber, false, timeout).await
    }

    /// Create a MOTH connection that waits for AMQP publisher confirmations.
    ///
    /// MQTT publishers already wait for PUBACK; the extra setting applies to
    /// AMQP 0.9.1 publishers. It is opt-in so existing flow publishers retain
    /// their current delivery behavior.
    pub async fn new_with_publisher_confirms(
        broker: &Broker,
        is_subscriber: bool,
        publisher_confirms: bool,
    ) -> Result<Box<dyn Moth>> {
        Self::new_with_publisher_confirms_and_timeout(broker, is_subscriber, publisher_confirms, DEFAULT_MOTH_TIMEOUT).await
    }

    pub async fn new_with_publisher_confirms_and_timeout(
        broker: &Broker,
        is_subscriber: bool,
        publisher_confirms: bool,
        timeout: Duration,
    ) -> Result<Box<dyn Moth>> {
        let scheme = broker.url.scheme();
        match scheme {
            "amqp" | "amqps" => {
                let m = amqp091::Amqp091::new_with_publisher_confirms_and_timeout(
                    broker,
                    is_subscriber,
                    publisher_confirms,
                    timeout,
                )
                .await?;
                Ok(Box::new(m))
            }
            "mqtt" | "mqtts" => {
                let m = mqtt::Mqtt::new_with_timeout(broker, is_subscriber, timeout).await?;
                Ok(Box::new(m))
            }
            "amqp1" | "amq1" => {
                // Placeholder for AMQP 1.0
                Err(anyhow::anyhow!("AMQP 1.0 protocol not yet implemented in sr3rs"))
            }
            _ => Err(anyhow::anyhow!("Unsupported protocol scheme: {}", scheme)),
        }
    }

    /// Purge persistent MQTT subscriber sessions for every configured
    /// instance of a queue. Other protocols manage queue cleanup through
    /// `delete_queue` and do not need this operation.
    pub async fn purge_mqtt_sessions(broker: &Broker, queue_name: &str, instances: u32) -> Result<()> {
        Self::purge_mqtt_sessions_with_timeout(broker, queue_name, instances, Duration::from_secs(10)).await
    }

    pub async fn purge_mqtt_sessions_with_timeout(
        broker: &Broker,
        queue_name: &str,
        instances: u32,
        timeout: Duration,
    ) -> Result<()> {
        if !matches!(broker.url.scheme(), "mqtt" | "mqtts") {
            return Ok(());
        }

        for instance in 1..=instances.max(1) {
            mqtt::Mqtt::purge_session_with_timeout(broker, queue_name, instance, timeout).await?;
        }

        Ok(())
    }
}
