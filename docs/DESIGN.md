# pipeflow Design Document

## Overview

pipeflow is a lightweight, configuration-driven data pipeline framework for Rust.
It follows the classic ETL pattern with a DAG (Directed Acyclic Graph) execution model.

```text
Source → Transform → Sink
```

Note: This is a design document. Some sections describe planned functionality that
is not implemented yet. For the current behavior and supported node types, see
`README.md`.

## Design Decisions

| Decision       | Choice                      | Rationale                                       |
| -------------- | --------------------------- | ----------------------------------------------- |
| Data Format    | `Message { meta, payload }` | Generic metadata + JSON payload                 |
| Remap DSL      | JSONPath-like               | Simple field mapping, e.g., `$.data.price`      |
| Window State   | Non-persistent              | Restart clears windows, acceptable trade-off    |
| Error Handling | Dead Letter Queue (planned) | Errors are intended to route to `internal::dlq` |
| Config         | YAML + DAG validation       | Declarative, cycle detection at load time       |

## Configuration Loading and Normalization (Implemented)

Pipeflow loads configuration via `Config::from_file(path)`:

- **File**: parse a single YAML file.
- **Directory**: load all `*.yaml` / `*.yml` files in **lexical order** and merge them.

After loading, the configuration is **normalized** and then **validated**:

- **Topology normalization**:
  - Resolve `outputs` (push-style wiring) into downstream `inputs` (pull-style wiring).
  - Merge `outputs`-derived inputs with explicit `inputs` (sorted + deduped).
- **Implicit internal sources**:
  - If `inputs` reference a built-in `internal::...` source that is not declared, it is auto-created.
- **Internal sink convenience default**:
  - A sink with `type: internal` but no `config.target` is normalized to `type: console` with `format: jsonl`.

Validation focuses on **pipeline wiring semantics** (unique IDs, references, emitter-only inputs,
unused nodes, cycle detection, and internal routing constraints). Node-specific `config` schemas
(e.g. required fields for `http_client`) are validated during `Engine::build()`.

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
}
```

### DeadLetter

```rust
pub struct DeadLetter {
    pub original: Message,
    pub error: String,
    pub node_id: String,
    pub node_type: NodeType,               // Source/Transform/Sink
    pub timestamp: i64,
    pub retry_count: u32,
}
```

## Node Types

### Sources

| Type          | Description               | Key Config             | Status      |
| ------------- | ------------------------- | ---------------------- | ----------- |
| `internal`    | Built-in internal sources | (see below)            | Implemented |
| `http_client` | HTTP polling              | url, interval, headers | Implemented |
| `http_server` | HTTP push/webhook         | bind, path, auth       | Planned     |
| `database`    | Database polling/CDC      | connection, query      | Planned     |
| `file`        | File watching             | path, mode             | Planned     |
| `websocket`   | WebSocket streaming       | url, subscribe_msg     | Planned     |

#### Internal Sources

Internal sources have fixed IDs that map to specific system channels:

| Source ID         | Data Structure | Description                       |
| ----------------- | -------------- | --------------------------------- |
| `internal::dlq`   | `DeadLetter`   | Receives failed messages from DLQ |
| `internal::event` | `Event`        | Receives internal system events   |
| `internal::alert` | `Alert`        | Receives alert notifications      |

**Event Structure**:

```rust
pub struct Event {
    pub name: String,                        // Event name/type
    pub payload: serde_json::Value,          // Event data
    pub labels: HashMap<String, String>,     // Key-value tags
    pub timestamp: i64,                      // Timestamp (ms)
}
```

**Alert Structure**:

```rust
pub struct Alert {
    pub name: String,
    pub severity: AlertSeverity,             // Info | Warning | Error | Critical
    pub message: String,
    pub labels: HashMap<String, String>,
    pub timestamp: i64,
}

pub enum AlertSeverity {
    Info,
    Warning,
    Error,
    Critical,
}
```

**Configuration Example**:

```yaml
pipeline:
  sources:
    - id: internal::dlq # Must use built-in ID
      type: internal

    - id: internal::event
      type: internal

    - id: internal::alert
      type: internal
```

### Transforms

Transforms use a multi-step pipeline architecture. Each transform contains one or more
steps that execute sequentially.

| Step Type | Description              | I/O Ratio | Status      |
| --------- | ------------------------ | --------- | ----------- |
| `filter`  | Conditional filtering    | 1:0/1     | Implemented |
| `remap`   | Field mapping            | 1:1       | Implemented |
| `window`  | Window-based aggregation | n:1       | Planned     |

**Configuration Example**:

```yaml
transforms:
  - id: process_data
    inputs: [source]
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

**Window Step (Planned)**:

```yaml
- type: window
  config:
    duration: "30s" # Trigger by time
    size: 10 # Trigger by count
    operation: merge # merge | select_one
    # For select_one: strategy can be first, last, max, min, sum, average
```

### Sinks

| Type        | Description             | Status      |
| ----------- | ----------------------- | ----------- |
| `blackhole` | Discard (default DLQ)   | Implemented |
| `console`   | Print to stdout         | Implemented |
| `internal`  | Send to internal source | Implemented |
| `file`      | Write to file           | Implemented |
| `sql`       | SQL Database insert     | Implemented |
| `redis`     | Redis operations        | Planned     |
| `notify`    | Email/Telegram/Webhook  | Planned     |
| `http_api`  | HTTP API calls          | Planned     |

## Buffer

> Note: The current implementation connects sources/transforms via `tokio::sync::broadcast`
> channels (`global.output_buffer_size` / per-node `output_buffer_size`). It does **not**
> implement the `global.buffer` / per-node `buffer` configuration schema described below yet.

Buffer is a unified mechanism that handles:

- **Memory buffering**: Bounded channel between nodes
- **Backpressure**: Flow control when downstream is slow
- **Disk persistence**: Optional WAL for reliable delivery (planned)

### Configuration Hierarchy

Buffers can be configured at two levels:

1. **Global level** (`global.buffer`): Default for all nodes
2. **Node level** (`buffer`): Override per source/transform/sink

```yaml
global:
  buffer:
    size: 1024 # Channel capacity (default: 1024)
    strategy: block # block | drop | disk

pipeline:
  sources:
    - id: high_volume_source
      type: http_server
      buffer: # Override global settings
        size: 4096
        strategy: drop # Drop oldest when full

  transforms:
    - id: slow_processor
      type: aggregate
      inputs: [high_volume_source]
      buffer:
        size: 2048

  sinks:
    - id: critical_db
      type: database
      inputs: [slow_processor]
      buffer:
        strategy: disk # Enable disk buffer for reliability
```

### Buffer Strategies

| Strategy | Behavior                            | Use Case                          |
| -------- | ----------------------------------- | --------------------------------- |
| `block`  | Sender blocks until space available | Default, preserves all messages   |
| `drop`   | Drop oldest messages when full      | High-throughput, lossy acceptable |
| `disk`   | Persist to disk before sending      | Reliable delivery required        |

### Disk Buffer (WAL)

Planned. When `strategy: disk` is enabled:

```yaml
buffer:
  strategy: disk
  disk:
    path: "./buffer" # Buffer directory
    max_size_mb: 1024 # Max disk usage
    flush_interval_secs: 5 # Flush interval
```

**Implementation**:

- JSONL file format (one JSON per line)
- Write-ahead: Persist before sending
- Recovery: Sequential scan on restart

## Dead Letter Queue (DLQ)

Planned. All processing errors are automatically routed to the DLQ:

```text
┌─────────┐     ┌───────────┐     ┌──────┐
│ Source  │────▶│ Transform │────▶│ Sink │
└────┬────┘     └─────┬─────┘     └───┬──┘
     │ error          │ error         │ error
     └────────────────┴───────────────┘
                      │
                      ▼
            ┌─────────────────┐
            │ internal::dlq   │
            └────────┬────────┘
                     │
                     ▼
            ┌─────────────────┐
            │  blackhole/file │  (configurable)
            └─────────────────┘
```

The `internal::dlq` source can be connected to any sink for custom handling:

```yaml
pipeline:
  sources:
    - id: internal::dlq
      type: internal

  sinks:
    - id: dlq_file
      type: file
      inputs: [internal::dlq]
      config:
        path: "./dead_letters.jsonl"
        rotate:
          max_size_mb: 100
          max_files: 5
```

### Cycle Prevention

Internal routing tracks `chain_depth` to prevent infinite loops:

```rust
if message.meta.chain_depth >= config.max_chain_depth {
    dlq.send(DeadLetter::chain_depth_exceeded(message));
    continue;
}
message.meta.chain_depth += 1;
```

## Core Traits

```rust
use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::message::{Message, SharedMessage};

// Source: Produces messages (fan-out via broadcast)
#[async_trait]
pub trait Source: Send + Sync {
    fn id(&self) -> &str;
    async fn run(
        &self,
        sender: broadcast::Sender<SharedMessage>,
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
    async fn process(&self, msg: SharedMessage) -> Result<()>;
}
```
