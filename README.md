# pipeflow

[![Crates.io](https://img.shields.io/crates/v/pipeflow.svg)](https://crates.io/crates/pipeflow)
[![Documentation](https://docs.rs/pipeflow/badge.svg)](https://docs.rs/pipeflow)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A lightweight, configuration-driven data pipeline framework for Rust.

```text
Source → Transform → Sink
```

## Features

- **YAML Configuration**: Declarative pipeline definition with DAG validation
- **Flexible Buffering**: Per-node buffer configuration with backpressure control
- **Dead Letter Queue**: Automatic error routing to `internal::dlq` source
- **Internal Sources**: Built-in `dlq`, `event`, and `alert` sources for system integration
- **Chain Depth Protection**: Prevents infinite loops in internal routing

## Quick Start

### Installation

```bash
cargo add pipeflow
```

### Configuration

Create a pipeline configuration file `pipeline.yaml`:

```yaml
global:
  buffer:
    size: 1024
    strategy: block # block | drop

pipeline:
  sources:
    - id: api_poller
      type: http_client
      config:
        url: "https://httpbin.org/json"
        interval: "10s"

  sinks:
    - id: console
      type: console
      inputs: [api_poller]
      config:
        format: pretty
```

### Run (Programmatic)

```rust
use pipeflow::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::from_file("pipeline.yaml")?;
    let engine = Engine::from_config(config)?;
    engine.run().await
}
```

## Node Types

### Sources

| Type          | Description              | Status      |
| ------------- | ------------------------ | ----------- |
| `internal`    | Built-in internal source | Implemented |
| `http_client` | HTTP polling             | Implemented |
| `http_server` | HTTP push/webhook        | Planned     |
| `database`    | Database polling/CDC     | Planned     |
| `file`        | File watching            | Planned     |
| `websocket`   | WebSocket streaming      | Planned     |

**Internal Sources** (fixed IDs):

- `internal::dlq` - Dead Letter Queue
- `internal::event` - System events
- `internal::alert` - Alert notifications

### Transforms

| Type        | Description              | I/O   | Status  |
| ----------- | ------------------------ | ----- | ------- |
| `remap`     | Field mapping            | 1:1   | Planned |
| `filter`    | Conditional filtering    | 1:0/1 | Planned |
| `aggregate` | Window-based aggregation | n:m   | Planned |

### Sinks

| Type        | Description              | Status      |
| ----------- | ------------------------ | ----------- |
| `blackhole` | Discard messages         | Implemented |
| `console`   | Print to stdout          | Implemented |
| `file`      | Write to file            | Planned     |
| `database`  | Database insert          | Planned     |
| `redis`     | Redis operations         | Planned     |
| `notify`    | Email/Telegram/Webhook   | Planned     |
| `http_api`  | HTTP API calls           | Planned     |
| `internal`  | Route to internal source | Planned     |

## Buffer Configuration

Buffers control message flow between nodes:

```yaml
global:
  buffer:
    size: 1024 # Channel capacity
    strategy: block # Backpressure strategy

pipeline:
  sinks:
    - id: reliable_db
      type: database
      inputs: [transform]
      buffer: # Override global settings
        strategy: disk # Enable disk buffer
        disk:
          path: "./buffer"
          max_size_mb: 1024
```

| Strategy | Behavior                            |
| -------- | ----------------------------------- |
| `block`  | Sender blocks until space available |
| `drop`   | Drop oldest messages when full      |
| `disk`   | Write-ahead log for reliability     |

## Dead Letter Queue

Failed messages are automatically routed to `internal::dlq`:

```yaml
pipeline:
  sources:
    - id: internal::dlq
      type: internal

  sinks:
    - id: dlq_handler
      type: file
      inputs: [internal::dlq]
      config:
        path: "./dead_letters.jsonl"
```

## CLI Commands

```bash
# Run pipeline
pipeflow run config.yaml [config2.yaml ...]

# Validate configuration
pipeflow config validate config.yaml

# Show merged configuration
pipeflow config show config.yaml --format yaml
```

## Development Status

| Component         | Status      |
| ----------------- | ----------- |
| Core Engine       | Implemented |
| Config Validation | Implemented |
| HTTP Client Source| Implemented |
| Internal Sources  | Implemented |
| Console Sink      | Implemented |
| Blackhole Sink    | Implemented |
| Transforms        | Planned     |
| Other Nodes       | Planned     |
| CLI               | Planned     |

## Documentation

See [docs/DESIGN.md](docs/DESIGN.md) for detailed design documentation.

## License

MIT
