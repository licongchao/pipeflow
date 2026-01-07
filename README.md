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
    strategy: block # block | drop | disk

pipeline:
  sources:
    - id: internal::event
      type: internal

  transforms:
    - id: filter_errors
      type: filter
      inputs: [internal::event]
      config:
        condition: '$.severity == "error"'

  sinks:
    - id: console
      type: console
      inputs: [filter_errors]
      config:
        format: pretty
```

### Run

```bash
pipeflow run pipeline.yaml
```

## Node Types

### Sources

| Type          | Description              |
| ------------- | ------------------------ |
| `internal`    | Built-in internal source |
| `http_client` | HTTP polling             |
| `http_server` | HTTP push/webhook        |
| `database`    | Database polling/CDC     |
| `file`        | File watching            |
| `websocket`   | WebSocket streaming      |

**Internal Sources** (fixed IDs):

- `internal::dlq` - Dead Letter Queue
- `internal::event` - System events
- `internal::alert` - Alert notifications

### Transforms

| Type        | Description              | I/O   |
| ----------- | ------------------------ | ----- |
| `remap`     | Field mapping            | 1:1   |
| `filter`    | Conditional filtering    | 1:0/1 |
| `aggregate` | Window-based aggregation | n:m   |

### Sinks

| Type        | Description              |
| ----------- | ------------------------ |
| `blackhole` | Discard messages         |
| `console`   | Print to stdout          |
| `file`      | Write to file            |
| `database`  | Database insert          |
| `redis`     | Redis operations         |
| `notify`    | Email/Telegram/Webhook   |
| `http_api`  | HTTP API calls           |
| `internal`  | Route to internal source |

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
| Core Engine       | In Progress |
| Internal Sources  | Implemented |
| Blackhole Sink    | Implemented |
| Config Validation | Implemented |
| Other Nodes       | Planned     |

## Documentation

See [docs/DESIGN.md](docs/DESIGN.md) for detailed design documentation.

## License

MIT
