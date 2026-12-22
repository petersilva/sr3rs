//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::broker::Broker;
use crate::message::Message;
use crate::moth::Moth;
use anyhow::Result;
use async_trait::async_trait;
use futures_util::{stream::StreamExt, FutureExt};
use lapin::{options::*, types::FieldTable, BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ExchangeKind};
use std::future::Future;
use std::time::Duration;

static CONNECTION_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

async fn await_with_timeout<T>(
    timeout: Duration,
    operation: &str,
    future: impl Future<Output = std::result::Result<T, lapin::Error>>,
) -> Result<T> {
    if timeout.is_zero() {
        Ok(future.await?)
    } else {
        tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| anyhow::anyhow!("{operation} timed out after {timeout:?}"))?
            .map_err(Into::into)
    }
}

pub struct Amqp091 {
    broker: Broker,
    connection: Connection,
    channel: Channel,
    publisher_confirms: bool,
    consumer: Option<Consumer>,
    queue_name: Option<String>,
    prefetch: u16,
    expire: Option<f64>,
    declare: bool,
    bind: bool,
    connection_id: String,
    timeout: Duration,
}

impl Amqp091 {
    pub async fn new(broker: &Broker, is_subscriber: bool) -> Result<Self> {
        Self::new_with_timeout(broker, is_subscriber, crate::moth::DEFAULT_MOTH_TIMEOUT).await
    }

    pub async fn new_with_timeout(broker: &Broker, is_subscriber: bool, timeout: Duration) -> Result<Self> {
        Self::new_with_publisher_confirms_and_timeout(broker, is_subscriber, false, timeout).await
    }

    pub async fn new_with_publisher_confirms(broker: &Broker, _is_subscriber: bool, publisher_confirms: bool) -> Result<Self> {
        Self::new_with_publisher_confirms_and_timeout(
            broker,
            _is_subscriber,
            publisher_confirms,
            crate::moth::DEFAULT_MOTH_TIMEOUT,
        )
        .await
    }

    pub async fn new_with_publisher_confirms_and_timeout(
        broker: &Broker,
        _is_subscriber: bool,
        publisher_confirms: bool,
        timeout: Duration,
    ) -> Result<Self> {
        let addr = broker.to_lapin_uri();
        let mut props = ConnectionProperties::default();

        let conn_num = CONNECTION_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let connection_id = format!("conn_{}", conn_num);

        let conn_name = format!("sr3rs-moth-{}", broker.user.as_deref().unwrap_or("unknown"));
        props.client_properties.insert(
            "connection_name".into(),
            lapin::types::AMQPValue::LongString(conn_name.into()),
        );

        //println!("MOTH: AMQP 0.9.1 connecting to {}", addr);
        let connection = await_with_timeout(
            timeout,
            &format!("AMQP connection to {}", broker.redacted()),
            Connection::connect(&addr, props),
        )
        .await?;
        let channel = await_with_timeout(
            timeout,
            &format!("AMQP channel setup to {}", broker.redacted()),
            connection.create_channel(),
        )
        .await?;
        if publisher_confirms {
            channel.confirm_select(ConfirmSelectOptions::default()).await?;
        }

        Ok(Self {
            broker: broker.clone(),
            connection,
            channel,
            publisher_confirms,
            consumer: None,
            queue_name: None,
            prefetch: 10,
            expire: None,
            declare: true,
            bind: true,
            connection_id,
            timeout,
        })
    }
}

#[async_trait]
impl Moth for Amqp091 {
    fn set_queue_options(&mut self, declare: bool, bind: bool) {
        self.declare = declare;
        self.bind = bind;
    }

    fn set_consume_options(&mut self, queue_name: &str, _instance: Option<u32>, prefetch: u16, expire: Option<f64>) {
        self.queue_name = Some(queue_name.to_string());
        self.prefetch = prefetch;
        self.expire = expire;
    }

    async fn declare_queue(&mut self, queue_name: &str) -> Result<()> {
        let mut args = FieldTable::default();
        if let Some(expire) = self.expire {
            let expire_ms = (expire * 1000.0) as u32;
            if expire_ms > 0 {
                args.insert("x-expires".into(), lapin::types::AMQPValue::LongUInt(expire_ms));
            }
        }

        let declared = await_with_timeout(
            self.timeout,
            &format!("declaring AMQP queue {queue_name}"),
            self.channel.queue_declare(
                queue_name,
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                args.clone(),
            ),
        )
        .await
        .map_err(|error| {
            log::error!(
                "MOTH: queue_declare failed for queue {}; subscription setup will retry: {}",
                queue_name,
                error
            );
            error
        })?;
        self.queue_name = Some(queue_name.to_string());
        log::info!(
            "MOTH: queue declared {} (messages waiting: {})",
            queue_name,
            declared.message_count()
        );
        Ok(())
    }

    async fn bind_queue(&mut self, queue_name: &str, exchange: &str, topic: &str) -> Result<()> {
        if !self.bind {
            return Ok(());
        }

        let mut args = FieldTable::default();
        if let Some(expire) = self.expire {
            let expire_ms = (expire * 1000.0) as u32;
            if expire_ms > 0 {
                args.insert("x-expires".into(), lapin::types::AMQPValue::LongUInt(expire_ms));
            }
        }

        let mut attempt = 0u64;
        let mut retry_delay = std::time::Duration::from_millis(500);
        loop {
            let mut reconnect = false;
            let bind_result = if self.timeout.is_zero() {
                self.channel
                    .queue_bind(
                        queue_name,
                        exchange,
                        topic,
                        QueueBindOptions::default(),
                        FieldTable::default(),
                    )
                    .await
                    .map_err(anyhow::Error::from)
            } else {
                match tokio::time::timeout(
                    self.timeout,
                    self.channel.queue_bind(
                        queue_name,
                        exchange,
                        topic,
                        QueueBindOptions::default(),
                        FieldTable::default(),
                    ),
                )
                .await
                {
                    Ok(result) => result.map_err(anyhow::Error::from),
                    Err(_) => {
                        reconnect = true;
                        Err(anyhow::anyhow!("queue_bind timed out after {:?}", self.timeout))
                    }
                }
            };
            match bind_result {
                Ok(_) => return Ok(()),
                Err(error) => {
                    attempt += 1;
                    log::warn!(
                        "MOTH: queue_bind attempt {} failed for queue {} to exchange {} topic {}: {}. Retrying in {:?}...",
                        attempt,
                        queue_name,
                        exchange,
                        topic,
                        error,
                        retry_delay
                    );
                    tokio::time::sleep(retry_delay).await;
                    retry_delay = (retry_delay * 2).min(std::time::Duration::from_secs(60));

                    if reconnect || self.is_closed() {
                        match Self::new_with_timeout(&self.broker, false, self.timeout).await {
                            Ok(fresh) => {
                                if let Err(e) = fresh
                                    .channel
                                    .queue_declare(
                                        queue_name,
                                        QueueDeclareOptions {
                                            durable: true,
                                            ..Default::default()
                                        },
                                        args.clone(),
                                    )
                                    .await
                                {
                                    log::warn!("MOTH: failed to restore queue {} after reconnect: {}", queue_name, e);
                                }
                                self.connection = fresh.connection;
                                self.channel = fresh.channel;
                            }
                            Err(e) => {
                                log::warn!("MOTH: reconnect failed while binding queue {}: {}", queue_name, e);
                            }
                        }
                    }
                }
            }
        }
    }

    async fn subscribe(&mut self, topics: &[String], exchange: &str, queue_name: &str) -> Result<()> {
        log::info!(
            "MOTH: AMQP 0.9.1 subscribing to topics {:?} on exchange {} with queue {}",
            topics,
            exchange,
            queue_name
        );
        if self.declare {
            self.declare_queue(queue_name).await?;
        } else {
            self.queue_name = Some(queue_name.to_string());
        }
        if self.bind {
            for topic in topics {
                self.bind_queue(queue_name, exchange, topic).await?;
            }
        }
        Ok(())
    }

    async fn start_consume(&mut self) -> Result<()> {
        if self.consumer.is_some() {
            return Ok(());
        }

        let queue_name = self
            .queue_name
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No queue to consume from. Call subscribe first."))?;

        self.channel.basic_qos(self.prefetch, BasicQosOptions::default()).await?;

        let consumer = self
            .channel
            .basic_consume(
                queue_name,
                "sr3rs-consumer",
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;

        self.consumer = Some(consumer);
        Ok(())
    }

    async fn consume(&mut self) -> Result<Option<Message>> {
        if self.consumer.is_none() {
            self.start_consume().await?;
        }
        let consumer = self.consumer.as_mut().unwrap();

        match consumer.next().await {
            Some(Ok(delivery)) => self.handle_delivery(delivery).await,
            Some(Err(e)) => Err(anyhow::Error::from(e)),
            None => {
                self.consumer = None;
                Ok(None)
            }
        }
    }

    async fn consume_now(&mut self) -> Result<Option<Message>> {
        if self.consumer.is_none() {
            return Ok(None);
        }
        let consumer = self.consumer.as_mut().unwrap();

        if let Some(res) = consumer.next().now_or_never() {
            match res {
                Some(Ok(delivery)) => self.handle_delivery(delivery).await,
                Some(Err(e)) => Err(anyhow::Error::from(e)),
                None => {
                    self.consumer = None;
                    Ok(None)
                }
            }
        } else {
            Ok(None)
        }
    }

    async fn ack(&mut self, ack_id: &str) -> Result<()> {
        if let Some((conn_id, tag_str)) = ack_id.split_once(':') {
            if conn_id != self.connection_id {
                log::warn!(
                    "ACK: skipping stale ack_id '{}' for current connection '{}'",
                    ack_id,
                    self.connection_id
                );
                return Ok(());
            }
            if let Ok(delivery_tag) = tag_str.parse::<u64>() {
                if let Err(e) = self.channel.basic_ack(delivery_tag, BasicAckOptions::default()).await {
                    log::warn!("ACK: basic_ack failed for delivery_tag {}: {}", delivery_tag, e);
                }
            }
        } else if let Ok(delivery_tag) = ack_id.parse::<u64>() {
            let _ = self.channel.basic_ack(delivery_tag, BasicAckOptions::default()).await;
        }
        Ok(())
    }

    async fn nack(&mut self, ack_id: &str) -> Result<()> {
        if let Some((conn_id, tag_str)) = ack_id.split_once(':') {
            if conn_id != self.connection_id {
                log::warn!(
                    "NACK: skipping stale ack_id '{}' for current connection '{}'",
                    ack_id,
                    self.connection_id
                );
                return Ok(());
            }
            if let Ok(delivery_tag) = tag_str.parse::<u64>() {
                if let Err(e) = self
                    .channel
                    .basic_nack(
                        delivery_tag,
                        BasicNackOptions {
                            requeue: true,
                            ..Default::default()
                        },
                    )
                    .await
                {
                    log::warn!("NACK: basic_nack failed for delivery_tag {}: {}", delivery_tag, e);
                }
            }
        } else if let Ok(delivery_tag) = ack_id.parse::<u64>() {
            let _ = self
                .channel
                .basic_nack(
                    delivery_tag,
                    BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    },
                )
                .await;
        }
        Ok(())
    }

    async fn publish(&mut self, exchange: &str, topic: &str, msg: &Message, options: &serde_json::Value) -> Result<()> {
        let version = msg.delete_on_post.get("format").map(|s| s.as_str()).unwrap_or("v03");

        if let Some((raw_body, mut headers_map, content_type)) = crate::postformat::export_any(msg, version, options) {
            let derived_topic = headers_map.remove("topic").unwrap_or_else(|| topic.to_string());

            let mut headers = FieldTable::default();
            for (k, v) in headers_map {
                headers.insert(k.into(), lapin::types::AMQPValue::LongString(v.into()));
            }

            let safe_topic = derived_topic.replace("#", "%23").replace("*", "%22");

            log::info!("moth/amqp091 publish 1: topic {:?}  exchange: {:?}", safe_topic, exchange);
            log::info!("moth/amqp091 publish 2: headers {:?} ", headers);
            log::info!("moth/amqp091 publish 3: body {:?} ", raw_body);

            // Python's behavior replaces '*' and '#' in the routing_key (topic).
            let confirmation = self
                .channel
                .basic_publish(
                    exchange,
                    &safe_topic,
                    BasicPublishOptions::default(),
                    raw_body.as_bytes(),
                    BasicProperties::default()
                        .with_delivery_mode(2) // Persistent
                        .with_content_type(content_type.into())
                        .with_headers(headers),
                )
                .await?;
            if self.publisher_confirms {
                let confirmation = confirmation.await?;
                if !confirmation.is_ack() {
                    anyhow::bail!("broker did not acknowledge publish to exchange {exchange}");
                }
            }
            Ok(())
        } else {
            Err(anyhow::anyhow!("Failed to export message using format {}", version))
        }
    }

    async fn declare_exchange(&mut self, exchange: &str, kind: &str) -> Result<()> {
        let amqp_kind = match kind {
            "topic" => ExchangeKind::Topic,
            "direct" => ExchangeKind::Direct,
            "fanout" => ExchangeKind::Fanout,
            _ => ExchangeKind::Topic,
        };

        await_with_timeout(
            self.timeout,
            &format!("declaring AMQP publisher exchange {exchange}"),
            self.channel.exchange_declare(
                exchange,
                amqp_kind,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            ),
        )
        .await?;
        Ok(())
    }

    async fn delete_queue(&mut self, queue_name: &str) -> Result<()> {
        self.channel.queue_delete(queue_name, QueueDeleteOptions::default()).await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(consumer) = &self.consumer {
            let _ = self
                .channel
                .basic_cancel(consumer.tag().as_str(), BasicCancelOptions::default())
                .await;
        }
        self.connection.close(0, "Moth closed").await?;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.connection.status().closed()
            || self.connection.status().closing()
            || self.connection.status().errored()
            || matches!(
                self.channel.status().state(),
                lapin::ChannelState::Closed | lapin::ChannelState::Closing | lapin::ChannelState::Error
            )
    }
}

impl Amqp091 {
    async fn handle_delivery(&mut self, delivery: lapin::message::Delivery) -> Result<Option<Message>> {
        let payload = &delivery.data;

        let mut headers = std::collections::HashMap::new();
        if let Some(amqp_headers) = delivery.properties.headers() {
            for (k, v) in amqp_headers.inner() {
                let val_str = match v {
                    lapin::types::AMQPValue::LongString(s) => s.to_string(),
                    lapin::types::AMQPValue::ShortString(s) => s.to_string(),
                    _ => format!("{:?}", v),
                };
                headers.insert(k.to_string(), val_str);
            }
        }

        let content_type = delivery
            .properties
            .content_type()
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "".to_string());

        let options = serde_json::json!({});
        let msg_opt = crate::postformat::import_any(payload, &headers, &content_type, &options);

        if let Some(mut msg) = msg_opt {
            msg.ack_id = Some(format!("{}:{}", self.connection_id, delivery.delivery_tag));
            msg.fields.insert("exchange".to_string(), delivery.exchange.to_string());
            Ok(Some(msg))
        } else {
            log::error!("Failed to decode message, acknowledging and dropping.");
            self.channel
                .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                .await?;
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::await_with_timeout;
    use std::time::Duration;

    #[test]
    fn test_ack_id_format_and_stale_check() {
        let conn_id = "conn_1";
        let delivery_tag: u64 = 42;
        let ack_id = format!("{}:{}", conn_id, delivery_tag);

        let (parsed_conn, parsed_tag) = ack_id.split_once(':').unwrap();
        assert_eq!(parsed_conn, "conn_1");
        assert_eq!(parsed_tag, "42");

        // Stale connection ID check
        let new_conn_id = "conn_2";
        assert_ne!(parsed_conn, new_conn_id);
    }

    #[tokio::test]
    async fn test_configured_timeout_bounds_amqp_operation() {
        let result = await_with_timeout(
            Duration::from_millis(10),
            "test AMQP operation",
            std::future::pending::<std::result::Result<(), lapin::Error>>(),
        )
        .await;

        assert!(result.unwrap_err().to_string().contains("timed out"));
    }
}
