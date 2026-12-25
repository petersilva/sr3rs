# Sarracenia v3 (SR3) Design Overview

This document provides a high-level overview of the class hierarchy and architectural pillars of Sarracenia v3, as analyzed by Gemini CLI.
It was then touched up by humans. This is the target for what was re-implemented by sr3rs.

---

## 1. Core Architectural Pillars

The Sarracenia v3 (SR3) codebase is organized into four primary architectural pillars, designed around abstract base classes that use the Factory pattern to instantiate specialized subclasses based on configuration or protocol requirements.

### Flow Architecture (`sarracenia.flow.Flow`)
The `Flow` class is the central engine of the SR3 "General Algorithm." It manages the lifecycle of a component, including gathering messages, filtering, performing work (e.g., downloads), and posting notifications.

*   **Base Class**: `sarracenia.flow.Flow`
*   **Key Subclasses**:
    *   `Poll`: For periodic polling of remote sources (e.g., HTTPS, FTP).
    *   `Subscribe`: For downloading files from Sarracenia brokers to local disk.
    *   `Sarra`: A hybrid that downloads files and re-posts notifications.
    *   `Sender`: For sending local files to remote destinations.
    *   `Shovel`: For forwarding notification messages without transferring files.
    *   `Watch`: For posting notifications when local files are created/modified.
    *   `Winnow`: For deduplicating messages from multiple redundant sources.

### Worklist

   The worklist is a set of lists of messages. Decisions about how to process messages received by code that sees the worklist later. 

    * worklist.incoming --> new messages to continue processing
    * worklist.ok       --> successfully processed
    * worklist.rejected --> messages to not be further processed.
    * worklist.failed   --> messages for which processing failed. Failed messages will be retried.
    * worklist.directories_ok --> list of directories created during processing.

    plugins work on messages on one worklist, and as they are processed, move them to another worklist.
    
   
### Plugin/Callback Architecture (`sarracenia.flowcb.FlowCB`)
The `FlowCB` class provides the extensibility model for SR3. Plugins are instantiated at runtime and hooked into specific "entry points" of the Flow algorithm.

*   **Base Class**: `sarracenia.flowcb.FlowCB`
*   **Specialized Base**: `sarracenia.flowcb.poll.Poll` (subclasses `FlowCB` for custom polling logic).
*   **Common Entry Points**: `after_accept` (filtering), `after_work` (post-transfer actions), `on_housekeeping` (periodic maintenance), `on_start`, and `on_stop`.

#### FlowCB Entry Points

* gather(message\_count\_max)  returns a list of messages received from a source.  Only retrieve upto message\_count\_max messages per call.
* after\_gather, after\_accept,  points accept a worklist on input. It iterates over the messages in worklist.incoming.
  * If the plugin decides not to further process the message, it moves it from worklist.incoming to worklist.rejected.
  * If a plugin tried to process a message, but the processing failed so it needs to be attempted again later, the message is moved from worklist.incoming to worklist.failed
  * If a plugin successfully processed a message, it is moved from worklist.incoming to worklist.ok
* work accepts the worklists as an argument. As it does the transfer or other processing required for the message, 
* after_work. iterates through worklist.ok,  

### Message Protocol Architecture (`sarracenia.moth.Moth`)
The `Moth` pillar (Messages Organized by Topic Headers) handles communication with message brokers. It abstracts protocol-specific details like connection management and acknowledgments.

*   **Base Class**: `sarracenia.moth.Moth`
*   **Key Subclasses**:
    *   `AMQP`: RabbitMQ and other AMQP 0.9.1 brokers.
    *   `MQTT`: For MQTT brokers (using `paho-mqtt`).
    *   `AMQ1`: For AMQP 1.0 support.
    *   `Pika`: Alternative AMQP implementation.

### Transfer Protocol Architecture (`sarracenia.transfer.Transfer`)
The `Transfer` pillar abstracts the mechanics of moving file data across various transport layers.

*   **Base Class**: `sarracenia.transfer.Transfer`
*   **Key Subclasses**:
    *   `File`: Local file system transfers.
    *   `SFTP`: Secure FTP (using `paramiko`).
    *   `HTTPS`: Web-based retrieval.
    *   `S3` / `Azure`: Cloud storage providers.

### Identity/Checksum Architecture (`sarracenia.identity.Identity`)
Identity handles the fingerprinting of files to ensure integrity and prevent redundant downloads.

*   **Base Class**: `sarracenia.identity.Identity`
*   **Subclasses**: `Sha512`, `Md5`, `Random`, and `Arbitrary`.

---

## 2. The Configuration System

The configuration classes (primarily in `sarracenia/config/`) are the **nervous system** of Sarracenia. They coordinate the "muscles" (Flow) and "organs" (Moth/Transfer) by providing instructions and maintaining state.

### The "Source of Truth" (`sarracenia.config.Config`)
The `Config` class is a universal context object passed to nearly every other class in the system.
*   **Option Parsing**: Handles `.conf` and `.inc` files, including "first-match-wins" logic for `accept`/`reject` rules.
*   **Variable Expansion**: Implements dynamic variables like `${YYYYMMDD}`, `${USER}`, and `${HOSTNAME}`.
*   **Type Safety**: Converts string-based config entries into proper Python types (durations to seconds, sizes to bytes, etc.).
*   **Legacy Support**: Contains complex mapping (`convert_to_v3`) to translate Sarracenia v2 directives into v3 equivalents.

It should be noted that the naming scheme for config options has some conventions about presentation to the user:
   * camelCase: the preferred form of most options in sarracenia 3.  (e.g. topicPrefix is better than topic_prefix)
   * subsytem_camelCase: in cases where there are many sub options for something, there may be a prefix word with an underscore.
         Since there are many post\_ settings, we have post\_topicPrefix preferred over post\_topic\_prefix.)

Variable used in the code should follow implementation language conventions, but information presented
to users should follow the above convention.

### Specialized Configuration Modules
*   **`credentials.py`**: Manages the `CredentialDB` for secure lookup of passwords and SSH keys.
*   **`subscription.py`**: Manages the relationship between a component and the message broker topics/queues.
*   **`publisher.py`**: Defines where and how a component re-posts notifications.

### State Management and Persistence
The configuration classes handle the "where" of the system:
*   **Path Resolution**: Determines where logs, PIDs, and state caches are stored.
*   **Queue Persistence**: Manages `.qname` files to ensure multiple instances of a component can share the same queue names for load balancing.

---

## 3. Summary of Relationships

- A **Flow** instance (the Algorithm) holds a **Moth** instance (the Communication) and one or more **Transfer** instances (the Transport).
- **FlowCB** plugins are loaded by the **Flow** and called during the execution of the General Algorithm.
- The **Config** object is the blueprint that tells the **Flow** factory which component to create and how to wire it to its protocols and plugins.




# Implementation Notes



## Implementation Plan: MQTTv5 Driver for sr3rs

### Background & Motivation
`sr3rs` requires an MQTT driver to communicate with MQTT brokers, complementing the existing AMQP 0.9.1 driver. It must closely follow the behavior of the Python `sarracenia` MQTT implementation, providing a familiar configuration semantics (e.g., using shared subscriptions by default, mapping AMQP exchanges to MQTT topic pre
fixes).

### Scope & Impact
*   **Dependencies**: Adding `rumqttc` crate for MQTTv5 support.
*   **Trait Adjustments**: Minor change to `Moth` trait to accommodate instance numbers for Client ID generation.
*   **Implementation**: Creating the `Mqtt` driver in `src/moth/mqtt.rs`.

### Proposed Solution

#### 1. Dependencies
Add `rumqttc = "0.24"` (or latest stable compatible version) to `Cargo.toml`.

#### 2. Moth Trait Update
Modify `src/moth.rs` to include the instance number in the configuration phase:
```rust
fn set_consume_options(&mut self, queue_name: &str, instance: Option<u32>, prefetch: u16, expire: Option<f64>);
```
*   Update the `Amqp091` implementation in `src/moth/amqp091.rs` to accept the new parameter (it can safely ignore it or log it for now).

#### 3. MQTT Driver Implementation (`src/moth/mqtt.rs`)
Implement the `Moth` trait for an `Mqtt` struct using `rumqttc::v5::AsyncClient`.

*   **Lazy Connection**: Because `rumqttc` requires the Client ID (`cid`) at the time of connection, and `queue_name`/`instance` are provided post-instantiation, the driver will hold the `Broker` connection details and initialize the `AsyncClient` and `EventLoop` on the first call to `start_consume()`, `subscribe()`, or `publ
ish()`.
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

### Verification & Testing
*   Ensure the project compiles with the new `Moth` trait signature across all drivers.
*   Verify lazy connection logic works properly for both publishers and subscribers.
*   (Optional if applicable) Add unit tests in `mqtt.rs` to verify topic formatting and Client ID generation logic.


