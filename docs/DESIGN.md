# pipeflow Design Document

## Overview

pipeflow is a lightweight, configuration-driven data pipeline framework for Rust.
It follows the classic ETL pattern with a DAG (Directed Acyclic Graph) execution model.

```text
Source → Transform → Sink
```

## Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Data Format | `Message { meta, payload }` | Generic metadata + JSON payload |
| Remap DSL | JSONPath-like | Simple field mapping, e.g., `$.data.price` |
| Window State | Non-persistent | Restart clears windows, acceptable trade-off |
| Backpressure | Bounded buffer, configurable | Block / DropOldest strategies |
| Disk Buffer | JSONL files | Simple, human-readable, sequential scan on recovery |
| Error Handling | Dead Letter Queue | All errors written to `dead_letters.jsonl` |

## Core Data Model

### Message

```rust
/// Message flowing through the pipeline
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
/// Error message written to DLQ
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

| Type          | Description                              | Key Config            |
| ------------- | ---------------------------------------- | --------------------- |
| `internal`    | Receives from sinks, enables event chain | name, max_chain_depth |
| `http_client` | HTTP polling                             | url, interval, header |
| `http_server` | HTTP push/webhook                        | bind, path, auth      |
| `database`    | Database polling/CDC                     | connection, query     |
| `file`        | File watching                            | path, mode            |
| `websocket`   | WebSocket streaming                      | url, subscribe_msg    |

**Built-in**: `internal::dead_letter` - Default DLQ source

### Transforms

| Type        | Description               | I/O Ratio |
| ----------- | ------------------------- | --------- |
| `remap`     | Field mapping             | 1:1       |
| `filter`    | Conditional filtering     | 1:0/1     |
| `aggregate` | Window-based aggregation  | n:m       |

**Aggregate Window Types**:

- `count`: Fixed count window
- `time`: Fixed time window (tumbling)

**Aggregate Strategies**:

- none, distinct, max, min, avg, sum, random, first, last, count

### Sinks

| Type              | Description              | Disk Buffer |
| ----------------- | ------------------------ | ----------- |
| `internal`        | Send to internal source  | No          |
| `blackhole`       | Discard                  | No          |
| `console`         | Print to stdout          | No          |
| `file`            | Write to file            | No          |
| `database`        | Database insert          | Yes         |
| `redis`           | Redis operations         | Yes         |
| `notify`          | Email/Telegram/Webhook   | Yes         |
| `http_api`        | HTTP API calls           | Yes         |
| `internal_action` | Internal function calls  | No          |

## Key Mechanisms

### Backpressure

```yaml
channel:
  capacity: 1024
  strategy: block  # block | drop_oldest
```

- **Block**: Upstream blocks until downstream consumes
- **DropOldest**: Drops oldest messages when buffer is full

### Disk Buffer

```yaml
sink:
  id: db_writer
  type: database
  buffer:
    type: disk
    path: "/var/lib/pipeflow/buffer"
    max_size_mb: 1024
    flush_interval_secs: 5
```

**Implementation**:

- JSONL file format (one JSON per line)
- Write-ahead: Persist before sending
- Recovery: Sequential scan on restart

### Dead Letter Queue (DLQ)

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
            │  file sink      │  (default: dead_letters.jsonl)
            └─────────────────┘
```

Default configuration:

```yaml
dead_letter:
  enabled: true
  default_sink:
    type: file
    path: "./dead_letters.jsonl"
    rotate:
      max_size_mb: 100
      max_files: 5
```

### Cycle Prevention

Internal sources track `chain_depth` to prevent infinite loops:

```rust
if message.meta.chain_depth >= config.max_chain_depth {
    dlq.send(DeadLetter::chain_depth_exceeded(message));
    continue;
}
message.meta.chain_depth += 1;
```

## Configuration Schema

```yaml
name: "my-pipeline"
version: "1.0"

channel:
  capacity: 1024
  strategy: block

dead_letter:
  enabled: true
  default_sink:
    type: file
    path: "./dead_letters.jsonl"

sources:
  - id: api_poller
    type: http_client
    config:
      url: "https://api.example.com/data"
      method: GET
      interval_secs: 60
      headers:
        Authorization: "Bearer ${API_KEY}"

transforms:
  - id: mapper
    type: remap
    input: api_poller
    config:
      mappings:
        price: "$.data.price"
        symbol: "$.data.symbol"

  - id: filter_high
    type: filter
    input: mapper
    config:
      condition:
        greater_than: { field: "price", value: 1000 }

sinks:
  - id: db_writer
    type: database
    input: mapper
    buffer:
      type: disk
      path: "/var/lib/pipeflow/db_buffer"
    config:
      connection: "${DATABASE_URL}"
      table: metrics

  - id: alerter
    type: notify
    input: filter_high
    config:
      telegram:
        bot_token: "${TG_TOKEN}"
        chat_id: "${TG_CHAT}"
```

## Module Structure

```text
src/
├── lib.rs                      # Public API
├── message.rs                  # Message, MessageMeta, DeadLetter
├── config.rs                   # YAML configuration parsing
├── engine.rs                   # DAG builder and executor
├── channel.rs                  # Backpressure channel
├── buffer.rs                   # JSONL disk buffer
├── error.rs                    # Error types (thiserror)
│
├── source.rs                   # Source trait
├── source/
│   ├── internal.rs             # Internal source (includes DLQ)
│   ├── http_client.rs
│   ├── http_server.rs
│   ├── database.rs
│   ├── file.rs
│   └── websocket.rs
│
├── transform.rs                # Transform trait
├── transform/
│   ├── remap.rs
│   ├── filter.rs
│   └── aggregate.rs
│
├── sink.rs                     # Sink trait
└── sink/
    ├── internal.rs
    ├── blackhole.rs
    ├── console.rs
    ├── file.rs
    ├── database.rs
    ├── redis.rs
    ├── notify.rs
    ├── http_api.rs
    └── internal_action.rs
```

## Core Traits

```rust
// Source: Produces messages
#[async_trait]
pub trait Source: Send + Sync {
    fn id(&self) -> &str;
    async fn run(&self, out: Sender<Message>, shutdown: Receiver<()>) -> Result<()>;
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
    async fn process(&self, msg: Message) -> Result<()>;
    fn buffer(&self) -> Option<&dyn DiskBuffer>;
}

// DiskBuffer: Persistence abstraction
#[async_trait]
pub trait DiskBuffer: Send + Sync {
    async fn push(&self, msg: &Message) -> Result<()>;
    async fn pop(&self) -> Result<Option<Message>>;
    async fn ack(&self, id: Uuid) -> Result<()>;
    async fn pending_count(&self) -> usize;
}
```

## Dependencies

| Purpose       | Crate               |
| ------------- | ------------------- |
| Async Runtime | `tokio`             |
| Channel       | `tokio::sync::mpsc` |
| JSON          | `serde_json`        |
| YAML          | `serde_yaml`        |
| HTTP Client   | `reqwest`           |
| HTTP Server   | `axum`              |
| WebSocket     | `tokio-tungstenite` |
| Database      | `sqlx`              |
| Redis         | `redis` (async)     |
| Tracing       | `tracing`           |
| Error         | `thiserror`         |
| UUID          | `uuid` (v7)         |
| Cron          | `cron`              |

## Implementation Phases

### Phase 1: Core Framework

1. Message data model
2. Core traits: Source, Transform, Sink
3. Channel with backpressure
4. Pipeline Engine (DAG builder/executor)
5. YAML configuration parsing
6. JSONL disk buffer
7. DLQ mechanism

### Phase 2: Basic Nodes

- Sources: `http_client`, `internal`
- Transforms: `remap`, `filter`
- Sinks: `console`, `file`, `internal`

### Phase 3: Complete Nodes

- Sources: `websocket`, `http_server`, `database`
- Transforms: `aggregate`
- Sinks: `database`, `redis`, `notify`, `http_api`

## Comparison with Vector

| Feature        | Vector              | pipeflow           |
| -------------- | ------------------- | ------------------ |
| Sources        | 100+                | ~10                |
| Transforms     | 30+                 | 3                  |
| Sinks          | 80+                 | ~10                |
| Transform DSL  | VRL (full language) | JSONPath (simple)  |
| Schema Support | Avro, JSON Schema   | JSON only          |
| Built-in DLQ   | No                  | **Yes**            |
| Hot Reload     | Yes                 | No                 |
| Binary Size    | ~50MB               | ~10MB              |
| Learning Curve | Steep               | Easy               |

### When to Use pipeflow

- Simple HTTP API data collection
- Lightweight alerting pipelines
- Resource-constrained environments
- Quick prototyping
- When you need built-in DLQ

### When to Use Vector

- Large-scale log aggregation (Kafka, ES)
- Complex data transformations (VRL)
- Enterprise observability pipelines
