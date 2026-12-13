//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use async_trait::async_trait;
use crate::moth::Moth;
use crate::broker::Broker;
use crate::message::Message;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use rumqttc::v5::{AsyncClient, MqttOptions, Event, Incoming};
use rumqttc::v5::mqttbytes::v5::{ConnectProperties, PubAckReason, Publish, PublishProperties};
use rumqttc::v5::mqttbytes::QoS;

static CONNECTION_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
const PUBLISH_ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub struct Mqtt {
    broker: Broker,
    is_subscriber: bool,
    client: Option<AsyncClient>,
    publish_rx: Mutex<Option<tokio::sync::mpsc::Receiver<Publish>>>,
    publish_ack_request_tx: Mutex<
        Option<
            tokio::sync::mpsc::UnboundedSender<
                tokio::sync::oneshot::Sender<(u16, PubAckReason)>,
            >,
        >,
    >,
    worker_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    unacked: Arc<Mutex<HashMap<u16, Publish>>>,
    queue_name: Option<String>,
    instance: Option<u32>,
    prefetch: u16,
    expire: Option<f64>,
    connection_id: String,
    closed: bool,
}

impl Mqtt {
    fn session_expiry_interval(expire: Option<f64>) -> u32 {
        expire
            .map(|seconds| {
                if seconds.is_finite() {
                    seconds.clamp(0.0, u32::MAX as f64) as u32
                } else if seconds.is_sign_positive() {
                    u32::MAX
                } else {
                    0
                }
            })
            .unwrap_or(u32::MAX)
    }

    pub async fn new(broker: &Broker, is_subscriber: bool) -> Result<Self> {
        let conn_num = CONNECTION_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let connection_id = format!("conn_{}", conn_num);

        Ok(Self {
            broker: broker.clone(),
            is_subscriber,
            client: None,
            publish_rx: Mutex::new(None),
            publish_ack_request_tx: Mutex::new(None),
            worker_handle: Mutex::new(None),
            unacked: Arc::new(Mutex::new(HashMap::new())),
            queue_name: None,
            instance: None,
            prefetch: 10,
            expire: None,
            connection_id,
            closed: false,
        })
    }

    pub fn format_client_id(queue_name: Option<&str>, instance: Option<u32>) -> String {
        if let Some(q) = queue_name {
            // The client id must always carry the instance id: when the
            // instance is unknown, default to the first instance (1).
            // Otherwise multiple instances of one flow would share a client
            // id and the broker would drop all but one.
            let inst = instance.unwrap_or(1);
            format!("{}_i{:02}", q, inst)
        } else {
            // MQTT 5 allows the broker to assign an ID to a clean-start
            // client. Publisher-only connections have no durable session.
            String::new()
        }
    }

    fn connection_options(
        broker: &Broker,
        client_id: String,
        clean_start: bool,
        session_expiry_interval: Option<u32>,
    ) -> MqttOptions {
        let is_tls = broker.url.scheme() == "mqtts";
        let host = broker.url.host_str().unwrap_or("localhost");
        let port = broker.url.port().unwrap_or(if is_tls { 8883 } else { 1883 });

        let mut options = MqttOptions::new(client_id, host, port);
        options.set_keep_alive(std::time::Duration::from_secs(60));
        options.set_clean_start(clean_start);

        if let Some(session_expiry_interval) = session_expiry_interval {
            let mut properties = ConnectProperties::new();
            properties.session_expiry_interval = Some(session_expiry_interval);
            options.set_connect_properties(properties);
        }

        if let Some(user) = &broker.user {
            let pass = broker.password.as_deref().unwrap_or("");
            options.set_credentials(user, pass);
        }

        if is_tls {
            options.set_transport(rumqttc::Transport::tls_with_default_config());
        }

        options
    }

    /// Delete one persistent MQTT subscriber session without subscribing to it.
    ///
    /// MQTT has no queue-delete packet. Connecting with the same client ID and
    /// Clean Start set discards that client's stored subscriptions and queued
    /// messages. A zero session expiry ensures the fresh, empty session is not
    /// retained when this cleanup connection disconnects.
    pub async fn purge_session(broker: &Broker, queue_name: &str, instance: u32) -> Result<()> {
        let client_id = Self::format_client_id(Some(queue_name), Some(instance));
        let options = Self::connection_options(broker, client_id.clone(), true, Some(0));
        let (client, mut eventloop) = AsyncClient::new(options, 16);
        let timeout = std::time::Duration::from_secs(10);

        let connack = tokio::time::timeout(timeout, async {
            loop {
                if let Event::Incoming(Incoming::ConnAck(connack)) = eventloop.poll().await? {
                    return Ok::<_, anyhow::Error>(connack);
                }
            }
        })
        .await
        .context("timed out connecting to MQTT broker to purge session")??;

        if connack.session_present {
            log::warn!(
                "MOTH MQTT: broker reported a resumed session while purging client_id '{}'",
                client_id
            );
        }

        client.disconnect().await?;
        tokio::time::timeout(timeout, async {
            loop {
                if matches!(
                    eventloop.poll().await?,
                    Event::Outgoing(rumqttc::Outgoing::Disconnect)
                ) {
                    return Ok::<_, anyhow::Error>(());
                }
            }
        })
        .await
        .context("timed out disconnecting after MQTT session purge")??;

        log::info!(
            "MOTH MQTT: purged persistent session for client_id '{}'",
            client_id
        );
        Ok(())
    }

    pub fn format_subscription_topic(queue_name: &str, exchange: &str, topic: &str) -> String {
        let mqtt_topic = topic.replace('.', "/").replace('*', "+");
        let full_topic = if !exchange.is_empty() && exchange != "/" {
            if mqtt_topic.starts_with(exchange) {
                mqtt_topic
            } else {
                format!("{}/{}", exchange.trim_end_matches('/'), mqtt_topic.trim_start_matches('/'))
            }
        } else {
            mqtt_topic
        };

        if !queue_name.is_empty() {
            format!("$share/{}/{}", queue_name, full_topic)
        } else {
            full_topic
        }
    }

    pub fn format_publish_topic(exchange: &str, topic: &str) -> String {
        let mqtt_topic = topic.replace('.', "/");
        let full_topic = if !exchange.is_empty() && exchange != "/" {
            if mqtt_topic.starts_with(exchange) {
                mqtt_topic
            } else {
                format!("{}/{}", exchange.trim_end_matches('/'), mqtt_topic.trim_start_matches('/'))
            }
        } else {
            mqtt_topic
        };

        full_topic.replace("#", "%23").replace("+", "%2B")
    }

    async fn ensure_connected(&mut self) -> Result<()> {
        if self.client.is_some() {
            return Ok(());
        }

        let persistent_session = self.is_subscriber && self.queue_name.is_some();
        let cid = if persistent_session {
            Self::format_client_id(self.queue_name.as_deref(), self.instance)
        } else {
            String::new()
        };
        let cid_for_log = if cid.is_empty() {
            "<broker-assigned>"
        } else {
            &cid
        };

        let host = self.broker.url.host_str().unwrap_or("localhost");
        let is_tls = self.broker.url.scheme() == "mqtts";
        let port = self.broker.url.port().unwrap_or(if is_tls { 8883 } else { 1883 });

        log::info!(
            "MOTH MQTT: connecting to {}:{} with client_id '{}' (tls: {})",
            host,
            port,
            cid_for_log,
            is_tls
        );

        let mut options = Self::connection_options(
            &self.broker,
            cid,
            !persistent_session,
            if persistent_session {
                Some(Self::session_expiry_interval(self.expire))
            } else {
                None
            },
        );
        options.set_manual_acks(true);

        let cap = ((self.prefetch as usize) * 10).max(256);
        let (client, mut eventloop) = AsyncClient::new(options, cap);
        let (tx, rx) = tokio::sync::mpsc::channel(cap);
        let (publish_ack_request_tx, mut publish_ack_request_rx) =
            tokio::sync::mpsc::unbounded_channel::<
                tokio::sync::oneshot::Sender<(u16, PubAckReason)>,
            >();

        let worker = tokio::spawn(async move {
            let mut pending_publish_acks = HashMap::new();
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Incoming::Publish(publish))) => {
                        if tx.send(publish).await.is_err() {
                            log::debug!("MOTH MQTT: publish receiver dropped, exiting background eventloop");
                            break;
                        }
                    }
                    Ok(Event::Incoming(Incoming::PubAck(puback))) => {
                        Self::route_publish_ack(
                            &mut pending_publish_acks,
                            puback.pkid,
                            puback.reason,
                        );
                    }
                    Ok(Event::Outgoing(rumqttc::Outgoing::Publish(packet_id)))
                        if packet_id != 0 =>
                    {
                        // rumqttc can emit this again when retransmitting an
                        // in-flight QoS 1 publish after a reconnect.
                        if pending_publish_acks.contains_key(&packet_id) {
                            continue;
                        }
                        while let Some(waiter) = publish_ack_request_rx.recv().await {
                            if waiter.is_closed() {
                                continue;
                            }
                            pending_publish_acks.insert(packet_id, waiter);
                            break;
                        }
                    }
                    Ok(Event::Incoming(Incoming::Disconnect(_))) => {
                        log::warn!("MOTH MQTT: broker disconnected");
                        break;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        if let rumqttc::v5::ConnectionError::MqttState(
                            rumqttc::v5::StateError::PubAckFail { reason },
                        ) = &e
                        {
                            let packet_id = pending_publish_acks
                                .iter()
                                .find(|(_, waiter)| !waiter.is_closed())
                                .map(|(packet_id, _)| *packet_id);
                            if let Some(packet_id) = packet_id {
                                Self::route_publish_ack(
                                    &mut pending_publish_acks,
                                    packet_id,
                                    *reason,
                                );
                            }
                        }
                        log::warn!("MOTH MQTT: eventloop error: {}", e);
                        tokio::time::sleep(tokio::time::Duration::from_millis(250)).await;
                    }
                }
            }
        });

        self.client = Some(client);
        *self.publish_rx.lock().await = Some(rx);
        *self.publish_ack_request_tx.lock().await = Some(publish_ack_request_tx);
        *self.worker_handle.lock().await = Some(worker);
        Ok(())
    }

    async fn handle_publish(&self, publish: Publish) -> Result<Option<Message>> {
        let payload = &publish.payload;
        let topic_str = String::from_utf8_lossy(&publish.topic).to_string();

        let exchange_name = topic_str.split('/').next().unwrap_or("").to_string();
        let raw_topic = if let Some(stripped) = topic_str.strip_prefix(&exchange_name) {
            stripped.trim_start_matches('/')
        } else {
            &topic_str
        };
        let dot_topic = raw_topic.replace('/', ".");

        let mut headers: HashMap<String, String> = HashMap::new();
        headers.insert("topic".to_string(), dot_topic.clone());

        let mut content_type = String::new();
        if let Some(props) = &publish.properties {
            for (k, v) in &props.user_properties {
                headers.insert(k.clone(), v.clone());
            }
            if let Some(ct) = &props.content_type {
                content_type = ct.clone();
            }
        }

        let options = serde_json::json!({});
        let msg_opt = crate::postformat::import_any(payload, &headers, &content_type, &options);

        if let Some(mut msg) = msg_opt {
            let pkid = publish.pkid;
            msg.ack_id = Some(format!("{}:{}", self.connection_id, pkid));

            msg.fields.insert("exchange".to_string(), exchange_name);
            msg.fields.insert("topic".to_string(), dot_topic);

            if publish.qos != QoS::AtMostOnce {
                self.unacked.lock().await.insert(pkid, publish);
            }

            Ok(Some(msg))
        } else {
            log::error!("MOTH MQTT: failed to decode message on topic {}, acknowledging and dropping.", topic_str);
            if publish.qos != QoS::AtMostOnce {
                if let Some(client) = &self.client {
                    let _ = client.ack(&publish).await;
                }
            }
            Ok(None)
        }
    }

    fn route_publish_ack(
        pending: &mut HashMap<
            u16,
            tokio::sync::oneshot::Sender<(u16, PubAckReason)>,
        >,
        packet_id: u16,
        reason: PubAckReason,
    ) {
        if let Some(waiter) = pending.remove(&packet_id) {
            let _ = waiter.send((packet_id, reason));
        } else {
            log::debug!(
                "MOTH MQTT: received unmatched PUBACK for packet id {}",
                packet_id
            );
        }
    }

    async fn wait_for_publish_ack(
        receiver: tokio::sync::oneshot::Receiver<(u16, PubAckReason)>,
    ) -> Result<()> {
        let (packet_id, reason) = tokio::time::timeout(PUBLISH_ACK_TIMEOUT, receiver)
            .await
            .context("timed out waiting for MQTT PUBACK")?
            .context("MQTT eventloop stopped before PUBACK")?;

        match reason {
            PubAckReason::Success => {
                log::debug!("MOTH MQTT: broker PUBACK received for packet id {}", packet_id);
                Ok(())
            }
            PubAckReason::NoMatchingSubscribers => {
                log::warn!(
                    "MOTH MQTT: broker PUBACK for packet id {} reports no matching subscribers",
                    packet_id
                );
                Ok(())
            }
            reason => anyhow::bail!(
                "MQTT broker rejected publish packet {} with PUBACK reason {:?}",
                packet_id,
                reason
            ),
        }
    }
}

#[async_trait]
impl Moth for Mqtt {
    fn set_consume_options(&mut self, queue_name: &str, instance: Option<u32>, prefetch: u16, expire: Option<f64>) {
        self.queue_name = Some(queue_name.to_string());
        self.instance = instance;
        self.prefetch = prefetch;
        self.expire = expire;
    }

    async fn subscribe(&mut self, topics: &[String], exchange: &str, queue_name: &str) -> Result<()> {
        if self.queue_name.is_none() && !queue_name.is_empty() {
            self.queue_name = Some(queue_name.to_string());
        }

        self.ensure_connected().await?;
        let client = self.client.as_ref().ok_or_else(|| anyhow::anyhow!("MQTT client not connected"))?;

        log::info!("MOTH MQTT subscribing to topics {:?} on exchange {} with queue {}", topics, exchange, queue_name);

        for topic in topics {
            let sub_topic = Self::format_subscription_topic(queue_name, exchange, topic);
            log::info!("MOTH MQTT: subscribing to: {}", sub_topic);
            client.subscribe(&sub_topic, QoS::AtLeastOnce).await?;
        }
        Ok(())
    }

    async fn start_consume(&mut self) -> Result<()> {
        self.ensure_connected().await?;
        Ok(())
    }

    async fn consume(&mut self) -> Result<Option<Message>> {
        self.ensure_connected().await?;
        let mut rx_guard = self.publish_rx.lock().await;
        let rx = rx_guard.as_mut().ok_or_else(|| anyhow::anyhow!("Publish receiver not initialized"))?;

        match rx.recv().await {
            Some(publish) => {
                drop(rx_guard);
                self.handle_publish(publish).await
            }
            None => {
                self.closed = true;
                Ok(None)
            }
        }
    }

    async fn consume_now(&mut self) -> Result<Option<Message>> {
        if self.client.is_none() {
            return Ok(None);
        }
        let mut rx_guard = self.publish_rx.lock().await;
        let rx = match rx_guard.as_mut() {
            Some(r) => r,
            None => return Ok(None),
        };

        match rx.try_recv() {
            Ok(publish) => {
                drop(rx_guard);
                self.handle_publish(publish).await
            }
            Err(_) => Ok(None),
        }
    }

    async fn ack(&mut self, ack_id: &str) -> Result<()> {
        if let Some((conn_id, tag_str)) = ack_id.split_once(':') {
            if conn_id != self.connection_id {
                log::warn!("ACK: skipping stale ack_id '{}' for current connection '{}'", ack_id, self.connection_id);
                return Ok(());
            }
            if let Ok(pkid) = tag_str.parse::<u16>() {
                let unacked = self.unacked.lock().await.remove(&pkid);
                if let Some(publish) = unacked {
                    if let Some(client) = &self.client {
                        if let Err(e) = client.ack(&publish).await {
                            log::warn!("ACK: mqtt ack failed for pkid {}: {}", pkid, e);
                        }
                    }
                }
            }
        } else if let Ok(pkid) = ack_id.parse::<u16>() {
            let unacked = self.unacked.lock().await.remove(&pkid);
            if let Some(publish) = unacked {
                if let Some(client) = &self.client {
                    let _ = client.ack(&publish).await;
                }
            }
        }
        Ok(())
    }

    async fn nack(&mut self, _ack_id: &str) -> Result<()> {
        // NACKs are not used in Sarracenia MQTT driver
        Ok(())
    }

    async fn publish(&mut self, exchange: &str, topic: &str, msg: &Message, options: &serde_json::Value) -> Result<()> {
        if self.is_subscriber {
            log::warn!("MOTH MQTT: publishing from a consumer instance");
        }
        self.ensure_connected().await?;
        let client = self.client.as_ref().ok_or_else(|| anyhow::anyhow!("MQTT client not connected"))?;

        let version = msg.delete_on_post.get("format").map(|s| s.as_str()).unwrap_or("v03");

        if let Some((raw_body, mut headers_map, content_type)) = crate::postformat::export_any(msg, version, options) {
            let derived_topic = headers_map.remove("topic").unwrap_or_else(|| topic.to_string());
            let safe_topic = Self::format_publish_topic(exchange, &derived_topic);

            let mut props = PublishProperties::default();
            if !content_type.is_empty() {
                props.content_type = Some(content_type);
            }
            for (k, v) in headers_map {
                props.user_properties.push((k, v));
            }

            log::info!("MOTH MQTT publish: topic={:?} exchange={:?}", safe_topic, exchange);

            let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
            self.publish_ack_request_tx
                .lock()
                .await
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("MQTT publish acknowledgment worker not initialized"))?
                .send(ack_tx)
                .map_err(|_| anyhow::anyhow!("MQTT publish acknowledgment worker stopped"))?;

            client.publish_with_properties(
                safe_topic,
                QoS::AtLeastOnce,
                false,
                raw_body.into_bytes(),
                props,
            ).await?;
            Self::wait_for_publish_ack(ack_rx).await?;

            Ok(())
        } else {
            Err(anyhow::anyhow!("Failed to export message using format {}", version))
        }
    }

    async fn declare_exchange(&mut self, _exchange: &str, _kind: &str) -> Result<()> {
        Ok(())
    }

    async fn declare_queue(&mut self, _queue_name: &str) -> Result<()> {
        Ok(())
    }

    async fn bind_queue(&mut self, queue_name: &str, exchange: &str, topic: &str) -> Result<()> {
        self.subscribe(&[topic.to_string()], exchange, queue_name).await
    }

    async fn delete_queue(&mut self, queue_name: &str) -> Result<()> {
        if self.client.is_some() {
            self.close().await?;
        }
        Self::purge_session(&self.broker, queue_name, self.instance.unwrap_or(1)).await
    }

    async fn close(&mut self) -> Result<()> {
        self.closed = true;
        if let Some(handle) = self.worker_handle.lock().await.take() {
            handle.abort();
        }
        if let Some(client) = &self.client {
            let _ = client.disconnect().await;
        }
        self.client = None;
        *self.publish_rx.lock().await = None;
        *self.publish_ack_request_tx.lock().await = None;
        self.unacked.lock().await.clear();
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_client_id() {
        assert_eq!(
            Mqtt::format_client_id(Some("q1"), Some(2)),
            "q1_i02"
        );
        assert_eq!(
            Mqtt::format_client_id(Some("q1"), None),
            "q1_i01"
        );
        assert_eq!(Mqtt::format_client_id(None, None), "");
    }

    #[test]
    fn test_session_expiry_interval() {
        assert_eq!(Mqtt::session_expiry_interval(None), u32::MAX);
        assert_eq!(Mqtt::session_expiry_interval(Some(600.9)), 600);
        assert_eq!(Mqtt::session_expiry_interval(Some(0.0)), 0);
        assert_eq!(Mqtt::session_expiry_interval(Some(-1.0)), 0);
        assert_eq!(Mqtt::session_expiry_interval(Some(f64::INFINITY)), u32::MAX);
    }

    #[test]
    fn test_purge_session_options_reset_the_stored_session() {
        let broker = Broker::parse("mqtt://alice@localhost/").unwrap();
        let options = Mqtt::connection_options(
            &broker,
            Mqtt::format_client_id(Some("q1"), Some(3)),
            true,
            Some(0),
        );

        assert_eq!(options.client_id(), "q1_i03");
        assert!(options.clean_start());
        assert_eq!(
            options
                .connect_properties()
                .and_then(|properties| properties.session_expiry_interval),
            Some(0)
        );
    }

    #[test]
    fn test_puback_is_routed_to_matching_waiter() {
        let mut pending = HashMap::new();
        let (ack_tx, mut ack_rx) = tokio::sync::oneshot::channel();
        pending.insert(42, ack_tx);

        Mqtt::route_publish_ack(&mut pending, 41, PubAckReason::Success);
        assert!(matches!(
            ack_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        Mqtt::route_publish_ack(&mut pending, 42, PubAckReason::Success);
        assert_eq!(
            ack_rx.try_recv().unwrap(),
            (42, PubAckReason::Success)
        );
    }

    #[tokio::test]
    async fn test_wait_for_publish_ack_rejects_negative_puback() {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        ack_tx.send((7, PubAckReason::NotAuthorized)).unwrap();

        let error = Mqtt::wait_for_publish_ack(ack_rx).await.unwrap_err();
        assert!(error.to_string().contains("NotAuthorized"));
    }

    #[test]
    fn test_format_subscription_topic() {
        // Dot-separated AMQP topic converted to slashes with # wildcard
        assert_eq!(
            Mqtt::format_subscription_topic("my_queue", "xpublic", "v03.post.#"),
            "$share/my_queue/xpublic/v03/post/#"
        );
        // AMQP single-level wildcard * converted to MQTT +
        assert_eq!(
            Mqtt::format_subscription_topic("my_queue", "xpublic", "v03.post.*"),
            "$share/my_queue/xpublic/v03/post/+"
        );
        // Topic already having slashes
        assert_eq!(
            Mqtt::format_subscription_topic("my_queue", "xpublic", "v02/post/#"),
            "$share/my_queue/xpublic/v02/post/#"
        );
        // Topic already having exchange
        assert_eq!(
            Mqtt::format_subscription_topic("my_queue", "xpublic", "xpublic/v02/post/#"),
            "$share/my_queue/xpublic/v02/post/#"
        );
        // Empty queue name
        assert_eq!(
            Mqtt::format_subscription_topic("", "xpublic", "v03.post.#"),
            "xpublic/v03/post/#"
        );
    }

    #[test]
    fn test_format_publish_topic() {
        // Dot-separated topic converted to slash-separated MQTT topic
        assert_eq!(
            Mqtt::format_publish_topic("xsarra", "v03.post.20200105.WXO-DD.meteocode.atl.csv"),
            "xsarra/v03/post/20200105/WXO-DD/meteocode/atl/csv"
        );
        // Slash-separated topic
        assert_eq!(
            Mqtt::format_publish_topic("xpublic", "v02/post/file_dir"),
            "xpublic/v02/post/file_dir"
        );
        // Wildcard sanitization in publish topic
        assert_eq!(
            Mqtt::format_publish_topic("xpublic", "v02.post.#.+"),
            "xpublic/v02/post/%23/%2B"
        );
    }

    #[test]
    fn test_mqtt_ack_id_format_and_stale_check() {
        let conn_id = "conn_1";
        let pkid: u16 = 42;
        let ack_id = format!("{}:{}", conn_id, pkid);

        let (parsed_conn, parsed_tag) = ack_id.split_once(':').unwrap();
        assert_eq!(parsed_conn, "conn_1");
        assert_eq!(parsed_tag, "42");
        assert_eq!(parsed_tag.parse::<u16>().unwrap(), 42);

        let new_conn_id = "conn_2";
        assert_ne!(parsed_conn, new_conn_id);
    }
}
