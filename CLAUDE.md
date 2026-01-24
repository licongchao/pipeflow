# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

pipeflow is a lightweight, configuration-driven data pipeline framework for Rust.
It implements a classic ETL pattern with DAG-based execution:

```text
Source → Transform → Sink
```

Pipelines are defined in YAML and validated at load time (duplicate IDs, missing `to` targets, cycle detection).

## Build & Test Commands

```bash
# Build
cargo build                          # Default features (http-client, file, notify)
cargo build --all-features           # All features
cargo build --no-default-features    # Core only

# Test
cargo test --all-features            # Full test suite
cargo test --test http_to_file_test  # Single integration test

# Lint & Format
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings

# Run pipeline
cargo run -- run configs/examples/source_http_poll.yaml
cargo run -- config validate configs/examples/source_http_poll.yaml
cargo run -- config graph configs/examples/source_http_poll.yaml    # Show pipeline DAG
cargo run -- config show configs/examples/source_http_poll.yaml     # Show merged config
cargo run -- -v run configs/examples/source_http_poll.yaml          # Verbose/debug output
```

## Architecture

### Core Modules (src/)

- **engine.rs** - DAG construction and async execution orchestrator.
  Creates per-node mpsc channels for transforms/sinks/internal, spawns tasks, handles graceful shutdown.
  Exports `PipelineMetrics` and `MetricsSnapshot` for observability.
- **config.rs** - YAML parsing with DAG validation (duplicate IDs, `to` references, cycle detection via DFS).
  Includes system configuration for API, notify silence, and active windows plus `pipeline.internal`.
- **message.rs** - `Message` (metadata + JSON payload) and `SharedMessage` (Arc-wrapped for fan-out).
- **api.rs** - Axum-based HTTP server for health checks, metrics, and config inspection (feature-gated: `api`).

### Node Types

**Sources** (src/source/):

- `http_client` - HTTP polling with configurable interval (feature-gated: `http-client`)
- `http_server` - HTTP webhook ingest (feature-gated: `http-server`)
- `file` - File tail/oneshot (feature-gated: `file`)
- `redis` - Redis polling (feature-gated: `redis`)
- `sql` - SQL polling (feature-gated: `database`)

**Transforms** (src/transform/):

- Multi-step pipeline architecture (`TransformPipeline` in pipeline.rs)
- Steps: `filter`, `compute`, `remap`, `split`, `switch`
- Step trait in step.rs, JSONPath extraction in json_path.rs

**Sinks** (src/sink/):

- `console` - stdout output (pretty/compact/text format)
- `file` - JSONL/TSV/CSV file output with optional rotation (size/age-based)
- `sql` - SQLite/PostgreSQL database output (feature-gated: `database`)
- `notify::email`/`notify::telegram`/`notify::webhook` - Notifications with silence/active windows (feature-gated: `notify`)
- `redis` - Redis operations (feature-gated: `redis`)
- `blackhole` - discard messages
- `http_client` - HTTP API calls (feature-gated: `http-client`)
- `http_server` - HTTP pull endpoint (feature-gated: `http-server`)

**Internal Channels** (configured under `pipeline.internal`):

- `internal::audit`, `internal::event`, `internal::notify`, `internal::metric`, `internal::dlq`

### API Server (feature-gated: `api`)

When enabled, provides HTTP endpoints for observability:

- `GET /health` - Returns `{"status": "ok"}`
- `GET /metrics` - Prometheus-format metrics
- `GET /config` - Current pipeline config (sensitive fields redacted)
- `GET /config/graph` - Pipeline topology as JSON (nodes + edges)

Binds to `127.0.0.1:8000` by default (localhost only for security).

### System Configuration

```yaml
system:
  channel_size: 256 # Default buffer for transform/sink/internal channels
  api:
    enabled: true # Enable API server (default: false)
    port: 8000 # API port (default: 8000)
    bind: "127.0.0.1" # Bind address (default: 127.0.0.1)
  notify:
    silence:
      window: "2h" # Silence duration after first notification
      key: "${node_id}" # Template for silence key grouping
    active_window:
      start: "09:00" # Start time (HH:MM)
      end: "18:00" # End time (HH:MM)
      timezone: "Asia/Shanghai"
      days: [Mon, Tue, Wed, Thu, Fri]
      bypass_severity: Critical # Always send for this severity
```

### Metrics

`PipelineMetrics` tracks runtime statistics (atomic counters):

- `messages_sent` - Total messages emitted by sources
- `messages_received` - Total messages processed by sinks
- `messages_dropped` - Messages dropped due to buffer overflow
- `errors` - Total processing errors
- `dlq_sent` - Messages routed to dead letter queue
- `audit_dropped` - Audit records dropped due to channel capacity

### Audit System

`Audit` records capture fine-grained operation details:

```rust
pub struct Audit {
    pub node_id: String,
    pub node_type: String,
    pub operation: String,           // e.g., "emit", "process", "write", "http_client"
    pub status: AuditStatus,         // Success or Failure
    pub message_id: Option<String>,
    pub duration_ms: u64,
    pub error: Option<String>,
    pub labels: HashMap<String, String>,  // e.g., {"outcome": "silenced"}
    pub timestamp: i64,
}
```

### Channel Architecture

Uses per-node `tokio::sync::mpsc` channels for transforms/sinks/internal, with `MessageSender`
handling fan-out to target channels. `SharedMessage` (`Arc<Message>`) enables efficient cloning.
Broadcast is used only for shutdown signaling.

### Feature Flags

- `http-client` (default) - HTTP polling source
- `file` (default) - File sink with rotation support
- `notify` (default) - Notification sinks (`notify::email|telegram|webhook`)
- `api` - HTTP API server for observability
- `database` - SQL sink (SQLite/PostgreSQL)
- `redis` - Redis sink
- `http-server` - HTTP server source and sink
- `test-utils` - Exposes internal APIs for integration tests
- `full` - All features combined

## Key Patterns

- Nodes implement `Source`, `Transform`, or `Sink` traits (all async_trait)
- Sink trait returns `SinkDecision` with optional audit labels
- Config validation runs before engine build
- Sources receive shutdown signal via broadcast channel
- Engine spawns: sinks first → transforms → sources (ensures receivers ready before senders)
- Sensitive config fields auto-redacted in API responses (token, password, secret, key, dsn)

## Integration Tests

Located in `tests/`. Use wiremock for HTTP mocking, tempfile for file sink tests.
Tests use `Engine::run_with_signal()` for controlled shutdown.

Key test files:

- `api_test.rs` - API endpoint tests
- `http_to_file_test.rs` - File sink rotation E2E
- `system_sink_test.rs` - Audit labels E2E

## Code Style Conventions

### Imports

- Use top-level `use` statements for std types (e.g., `use std::sync::Arc;`)
- Avoid inline `std::sync::Arc::new()` - prefer `Arc::new()` with top-level import
- Group imports: std → external crates → local crate (enforced by `.rustfmt.toml`)

### Component Structure

All Sources, Sinks, and Transforms follow this pattern:

```rust
// 1. Config struct with serde attributes
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XxxConfig { ... }

// 2. Validation method
impl XxxConfig {
    fn validate_and_normalize(&mut self) -> Result<()> { ... }
}

// 3. Implementation struct
pub struct Xxx { ... }

// 4. Constructor with validation
impl Xxx {
    pub fn new(id: impl Into<String>, config: XxxConfig) -> Result<Self> { ... }
}

// 5. Trait implementation
#[async_trait]
impl Source/Sink/Transform for Xxx { ... }
```

### Sink Trait

Sinks return `SinkDecision` to provide audit metadata:

```rust
pub struct SinkDecision {
    pub labels: Option<HashMap<String, String>>,
}

#[async_trait]
pub trait Sink: Send + Sync {
    fn id(&self) -> &str;
    async fn process(&self, msg: SharedMessage) -> Result<SinkDecision>;
}
```

### Error Handling

Use factory methods from `crate::error::Error`:

- `Error::config("message")` - configuration errors
- `Error::source("message")` - source execution errors
- `Error::sink("message")` - sink execution errors
- `Error::transform("message")` - transform processing errors

### Logging

Use structured tracing fields:

- String fields: `field = %value` (Display trait)
- Complex types: `field = ?value` (Debug trait)
- Example: `tracing::info!(source_id = %self.id, mode = ?self.mode, "Started")`

### Testing

- Unit tests: `#[cfg(test)] mod tests { ... }` at file bottom
- Use `unwrap()` in unit tests, `expect("descriptive message")` in integration tests
- Integration tests in `tests/` directory use `common.rs` helpers
