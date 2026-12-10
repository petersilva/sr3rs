# Sarracenia v3 (SR3) Design Overview

This document provides a high-level overview of the class hierarchy and architectural pillars of Sarracenia v3, as analyzed by Gemini CLI.
It was then touched up by humans.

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
