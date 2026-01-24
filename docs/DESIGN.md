# pipeflow Design Document

[中文](DESIGN_CN.md)

## Overview

pipeflow is a lightweight, configuration-driven data pipeline framework for Rust.
It follows the classic ETL pattern with a DAG (Directed Acyclic Graph) execution model.

```text
Source → Transform → Sink
```

This document describes the architecture and design decisions of pipeflow.
For configuration details and quick start, see [README.md](../README.md).

## Design Decisions

| Decision       | Choice                      | Rationale                                              |
| -------------- | --------------------------- | ------------------------------------------------------ |
| Data Format    | `Message { meta, payload }` | Generic metadata + JSON payload                        |
| Remap DSL      | JSONPath-like               | Simple field mapping, e.g., `$.data.price`             |
| Channel Model  | Per-node `mpsc` channels    | Bounded queues with explicit backpressure + drops      |
| Error Handling | Internal channels           | Failed messages → DLQ, errors → Event, alerts → Notify |
| Config         | YAML + DAG validation       | Declarative, cycle detection at load time              |

## Configuration Loading and Normalization (Implemented)

Pipeflow loads configuration via `Config::from_file(path)`:

- **File**: parse a single YAML file.
- **Directory**: load all `*.yaml` / `*.yml` files in **lexical order** and merge them.

After loading, the configuration is **normalized** and then **validated**:

- **Internal channels**:
  - Built-in channels are available under `internal::audit/event/notify/metric/dlq`.
  - Routing and logging live under `pipeline.internal` (channels are optional and can be empty).
  - Default channel buffer size comes from `system.channel_size`, with per-node `channel_size` overrides.

Validation focuses on **pipeline wiring semantics** (unique IDs, references, missing `to` targets,
unused nodes, cycle detection, and internal routing constraints). Node-specific `config` schemas
(e.g. required fields for `http_client`) are validated during `Engine::build()`.

## Pipeline Wiring Model

Pipeflow supports flexible DAG wiring:

- **Sources** declare a non-empty `to` (downstream transforms, sinks, or internal channels).
- **Transforms** declare a non-empty `to` (downstream transforms, sinks, or internal channels).
- **Transform chaining** is supported for multi-stage processing.
- **Transforms** may omit `steps` to act as pass-through routers.
- **Sinks** are terminal nodes and do not declare `to`; their target is defined by sink type/config.
- **Transforms/Sinks/Internal** each have a bounded channel (`channel_size` override, default `system.channel_size`).
- **Internal channels** may have empty `to` (messages are logged/dropped).
- **Switch** steps can override per-message targets; `routes[*].to` and `default_to` must be subsets of the transform’s `to`.

Example transform chain:

```yaml
transforms:
  - id: stage1
    to: [stage2] # Output to another transform
  - id: stage2
    to: [sink]
```

## Core Data Model

### Message

```rust
pub struct Message {
    pub meta: MessageMeta,
    pub payload: serde_json::Value,
}

pub struct MessageMeta {
    pub id: Uuid,                          // UUIDv7 for time-ordering
    pub timestamp: i64,                    // Created timestamp (ms)
    pub source_node: String,               // Originating node ID
    pub correlation_id: Option<Uuid>,      // For tracing event chains
    pub chain_depth: u8,                   // Prevents infinite loops
    pub tags: HashMap<String, String>,     // Custom key-value pairs
    pub ttl: Option<serde_json::Value>,    // Optional TTL from source config
    pub route_targets: Option<Vec<String>>, // Internal routing override (switch, not serialized)
}
```

### Internal Channels (Implemented)

Internal channels handle error routing and observability:

| Channel | ID                 | Data Type | Description                             |
| ------- | ------------------ | --------- | --------------------------------------- |
| DLQ     | `internal::dlq`     | `Message` | Original message that failed processing |
| Event   | `internal::event`   | `Event`   | Structured error information            |
| Audit   | `internal::audit`   | `Audit`   | Per-node success/failure records        |
| Notify  | `internal::notify`  | `Notify`  | Notification payloads                   |
| Metric  | `internal::metric`  | `Metric`  | Runtime metrics                         |

Internal channels validate `msg.payload` against their schema. Invalid payloads are dropped
with a warning. If a message targets a non-internal node, the payload is treated as a regular
user message (arbitrary JSON).

Internal channel logging can be enabled/disabled and leveled per channel via
`pipeline.internal.*.log`. Default log levels: audit/metric=`debug`, notify=`info`,
event/dlq=`warn`.

**Routing behavior**:

- Transform/Sink errors → DLQ (original message) + Event (error details)
- Buffer overflow → Event (error details) + Notify (optional alert)
- Source errors → Event (error details) only
- Source/Transform/Sink operations → Audit (success/failure records)

### PipelineMetrics (Implemented)

```rust
pub struct PipelineMetrics {
    pub messages_sent: AtomicU64,      // Total messages sent by sources
    pub messages_received: AtomicU64,  // Total messages received by sinks
    pub messages_dropped: AtomicU64,   // Total messages dropped (buffer overflow)
    pub errors: AtomicU64,             // Total processing errors
    pub dlq_sent: AtomicU64,           // Total messages sent to DLQ
    pub audit_dropped: AtomicU64,      // Total audit records dropped
}
```

Access via `Engine::metrics()` to get a snapshot of current values.

## Node Types

### Sources

| Type          | Description         | Key Config                   | Status      |
| ------------- | ------------------- | ---------------------------- | ----------- |
| `http_client` | HTTP polling        | urls, interval, headers, auth | Implemented |
| `http_server` | HTTP push/webhook   | bind, path, auth             | Implemented |
| `sql`         | SQL polling         | connection, query            | Implemented |
| `file`        | File watching       | path, mode                   | Implemented |
| `redis`       | Redis key polling   | url, key, interval           | Implemented |

#### Internal Channel Schemas

Internal channels have fixed IDs and payload schemas:

| Channel ID           | Data Structure | Description                               |
| -------------------- | -------------- | ----------------------------------------- |
| `internal::dlq`      | `Message`      | Original messages that failed processing |
| `internal::event`    | `Event`        | Structured error/event info               |
| `internal::audit`    | `Audit`        | Per-node audit records                    |
| `internal::notify`   | `Notify`       | Notification payloads                     |
| `internal::metric`   | `Metric`       | Runtime metrics                           |

**Event Structure**:

```rust
pub struct Event {
    pub name: String,                        // Event name/type
    pub payload: serde_json::Value,          // Event data
    pub labels: HashMap<String, String>,     // Key-value tags
    pub timestamp: i64,                      // Timestamp (ms)
}
```

**Audit Structure**:

```rust
pub struct Audit {
    pub node_id: String,
    pub node_type: String,                    // source | transform | sink
    pub operation: String,
    pub status: AuditStatus,                  // Success | Failure
    pub message_id: Option<String>,
    pub duration_ms: u64,
    pub error: Option<String>,
    pub labels: HashMap<String, String>,
    pub timestamp: i64,
}
```

Internal channels are configured under `pipeline.internal` and do not need to be declared as nodes.

### Transforms

Transforms use a multi-step pipeline architecture. Each transform contains zero or more
steps that execute sequentially.

| Step Type | Description                  | I/O Ratio | Status      |
| --------- | ---------------------------- | --------- | ----------- |
| `filter`  | Conditional filtering        | 1:0/1     | Implemented |
| `compute` | Math expression eval         | 1:1       | Implemented |
| `remap`   | Field mapping                | 1:1       | Implemented |
| `split`   | Split 1 to N messages         | 1:N       | Implemented |
| `switch`  | Route to different targets   | 1:1       | Implemented |

**Configuration Example**:

```yaml
transforms:
  - id: process_data
    to: [sink]
    steps:
      # Step 1: Remap fields
      - type: remap
        config:
          mappings:
            # Extract from source path
            - from: "$.data.user_id"
              to: "$.user_id"
            # Static value assignment
            - value: "processed"
              to: "$.status"
            # Template string with interpolation
            - from: "User: {{ $.data.name }} (ID: {{ $.data.user_id }})"
              to: "$.description"
          keep_unmapped: false

      # Step 2: Filter (single condition)
      - type: filter
        config:
          field: "$.status"
          operator: eq
          value: "active"

      # Step 2 alternative: Filter (multiple conditions)
      - type: filter
        config:
          mode: and # or "or"
          conditions:
            - field: "$.status"
              operator: eq
              value: "active"
            - field: "$.score"
              operator: ge
              value: 50
```

**Filter Operators**:

| Operator   | Description                     |
| ---------- | ------------------------------- |
| `eq`       | Equal                           |
| `ne`       | Not equal                       |
| `gt`       | Greater than                    |
| `ge`       | Greater than or equal           |
| `lt`       | Less than                       |
| `le`       | Less than or equal              |
| `abs_gt`   | Absolute value greater than     |
| `abs_ge`   | Absolute value greater or equal |
| `abs_lt`   | Absolute value less than        |
| `abs_le`   | Absolute value less or equal    |
| `contains` | String contains                 |
| `matches`  | Regex match                     |

### Sinks

| Type               | Description            | Status      |
| ------------------ | ---------------------- | ----------- |
| `blackhole`        | Discard messages       | Implemented |
| `console`          | Print to stdout        | Implemented |
| `file`             | Write to file          | Implemented |
| `sql`              | SQL database insert    | Implemented |
| `redis`            | Redis operations       | Implemented |
| `http_client`      | HTTP API calls         | Implemented |
| `http_server`      | HTTP pull endpoint     | Implemented |
| `notify::email`    | Email notifications    | Implemented |
| `notify::telegram` | Telegram notifications | Implemented |
| `notify::webhook`  | Webhook notifications  | Implemented |

Each sink has its own channel and optional `channel_size` override.

## Dead Letter Queue (DLQ) (Implemented)

Processing errors are automatically routed to internal channels:

```text
┌─────────┐     ┌───────────┐     ┌──────┐
│ Source  │────▶│ Transform │────▶│ Sink │
└────┬────┘     └─────┬─────┘     └───┬──┘
     │                │ error         │ error
     │                ├───────────────┤
     │                │               │
     │                ▼               ▼
     │      ┌─────────────────┐ ┌──────────────────┐
     │      │ internal::dlq   │ │ internal::event  │
     │      │  (original msg) │ │  (error details) │
     │      └─────────────────┘ └──────────────────┘
     │
     └─────▶ internal::event (error details only)
```

**Routing behavior**:

- Transform/Sink errors → DLQ (original message) + Event (error details)
- Buffer overflow → Event (error details) + Notify (user alert)

The `internal::dlq` channel can be connected to any sink or transform for custom handling:

```yaml
pipeline:
  internal:
    dlq:
      to: [dlq_to_file]
  transforms:
    - id: dlq_to_file
      to: [dlq_file]

  sinks:
    - id: dlq_file
      type: file
      config:
        path: "./dead_letters.jsonl"
```

### Cycle Prevention

Messages originating from `internal::dlq` are not re-routed to DLQ on failure
to prevent infinite loops. The `chain_depth` field in message metadata provides
additional protection (max depth: 8).

### Drop Behavior

All node channels are bounded. When a target channel is full, the message is dropped, a warning
is logged, `messages_dropped` is incremented, and an internal event may be emitted for visibility.
If a target channel is closed, the message is dropped with a debug log.

## Core Traits

```rust
use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::message::{Message, SharedMessage};
use crate::sink::SinkDecision;
use crate::source::MessageSender;

// Source: Produces messages (fan-out via MessageSender + mpsc targets)
#[async_trait]
pub trait Source: Send + Sync {
    fn id(&self) -> &str;
    async fn run(
        &self,
        sender: MessageSender,
        shutdown: broadcast::Receiver<()>,
    ) -> Result<()>;
}

// Transform: Processes messages (1:n)
#[async_trait]
pub trait Transform: Send + Sync {
    fn id(&self) -> &str;
    async fn process(&self, msg: Message) -> Result<Vec<Message>>;
}

// Sink: Consumes messages
#[async_trait]
pub trait Sink: Send + Sync {
    fn id(&self) -> &str;
    async fn process(&self, msg: SharedMessage) -> Result<SinkDecision>;
}
```
