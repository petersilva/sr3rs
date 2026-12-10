# Implementation Plan: MQTTv5 Driver for sr3rs

## Background & Motivation
`sr3rs` requires an MQTT driver to communicate with MQTT brokers, complementing the existing AMQP 0.9.1 driver. It must closely follow the behavior of the Python `sarracenia` MQTT implementation, providing a familiar configuration semantics (e.g., using shared subscriptions by default, mapping AMQP exchanges to MQTT topic prefixes).

## Scope & Impact
*   **Dependencies**: Adding `rumqttc` crate for MQTTv5 support.
*   **Trait Adjustments**: Minor change to `Moth` trait to accommodate instance numbers for Client ID generation.
*   **Implementation**: Creating the `Mqtt` driver in `src/moth/mqtt.rs`.

## Proposed Solution

### 1. Dependencies
Add `rumqttc = "0.24"` (or latest stable compatible version) to `Cargo.toml`.

### 2. Moth Trait Update
Modify `src/moth.rs` to include the instance number in the configuration phase:
```rust
fn set_consume_options(&mut self, queue_name: &str, instance: Option<u32>, prefetch: u16, expire: Option<f64>);
```
*   Update the `Amqp091` implementation in `src/moth/amqp091.rs` to accept the new parameter (it can safely ignore it or log it for now).

### 3. MQTT Driver Implementation (`src/moth/mqtt.rs`)
Implement the `Moth` trait for an `Mqtt` struct using `rumqttc::v5::AsyncClient`.

*   **Lazy Connection**: Because `rumqttc` requires the Client ID (`cid`) at the time of connection, and `queue_name`/`instance` are provided post-instantiation, the driver will hold the `Broker` connection details and initialize the `AsyncClient` and `EventLoop` on the first call to `start_consume()`, `subscribe()`, or `publish()`.
*   **Client ID Generation**: 
    *   If `queue_name` and `instance` are provided: `{queue_name}_i{instance:02}`
    *   Fallback for publishers without a queue name: Generate a random string or use a generic publisher ID.
*   **Subscribe**:
    *   Always use MQTTv5 Shared Subscriptions to enable load balancing.
    *   Format: `$share/{queue_name}/{exchange}/{topic}`. (Intentionally omitting the instance number from the Share Name to ensure proper load balancing, as agreed).
    *   QoS: Default to `QoS::AtLeastOnce` (QoS 1).
*   **Publish**:
    *   Construct the target topic by prepending the exchange: `{exchange}/{topic}`.
    *   QoS: Default to `QoS::AtLeastOnce` (QoS 1).
    *   Include headers as MQTTv5 User Properties.
*   **Consume**:
    *   Poll the `EventLoop`. 
    *   On `Event::Incoming(Packet::Publish)`, extract the payload and User Properties.
    *   Convert to `sr3rs::Message`, similar to the AMQP driver.
*   **Ack / Nack**:
    *   Initialize `rumqttc` with `mqttoptions.set_manual_acks(true)`.
    *   In the `ack(ack_id)` method, parse the `ack_id` (which will store the packet identifier/delivery tag mapped to the packet).
    *   Call `client.ack()` (or use the request channel to send a PUBACK) for the corresponding message to acknowledge it.
    *   `nack()` will remain a no-op returning `Ok(())`, as MQTT does not natively support message rejection after delivery in the same way AMQP does.
*   **No-ops**: `declare_exchange` and `delete_queue` will return `Ok(())`.

## Verification & Testing
*   Ensure the project compiles with the new `Moth` trait signature across all drivers.
*   Verify lazy connection logic works properly for both publishers and subscribers.
*   (Optional if applicable) Add unit tests in `mqtt.rs` to verify topic formatting and Client ID generation logic.