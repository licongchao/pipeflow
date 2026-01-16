# Pipeflow Code Navigation Guide

[中文](PROJECT_IMPL_CN.md)

This guide helps developers quickly navigate the codebase. For architecture details,
see [DESIGN.md](DESIGN.md). For configuration reference, see [configuration/INDEX.md](configuration/INDEX.md).

## Directory Structure

```text
src/
├── lib.rs              # Library entry, public API exports
├── main.rs             # CLI entry point
├── config/             # YAML parsing, DAG validation
├── engine.rs           # Core scheduler, node lifecycle
├── error.rs            # Error types and factory methods
├── api.rs              # Management API endpoints
├── common/
│   ├── message.rs      # Message struct, SharedMessage
│   ├── types.rs        # Event, Audit, Notify types
│   └── http.rs         # HTTP auth helpers
├── source/             # Data producers
├── transform/          # Data processors
└── sink/               # Data consumers
```

## Key Entry Points

| Task                     | Start Here                                       |
| ------------------------ | ------------------------------------------------ |
| Understand message flow  | `src/engine.rs` → `run()` method                 |
| Add a new Source         | `src/source/mod.rs` → implement `Source` trait   |
| Add a new Sink           | `src/sink/mod.rs` → implement `Sink` trait       |
| Add a new Transform step | `src/transform/step.rs` → implement `Step` trait |
| Modify config validation | `src/config/mod.rs` → `validate()` method        |

## Component Patterns

All Sources, Sinks, and Transforms follow this pattern:

```rust
// 1. Config struct with serde
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XxxConfig { ... }

// 2. Validation in config
impl XxxConfig {
    fn validate_and_normalize(&mut self) -> Result<()> { ... }
}

// 3. Implementation struct
pub struct Xxx { id: String, ... }

// 4. Constructor with validation
impl Xxx {
    pub fn new(id: impl Into<String>, config: XxxConfig) -> Result<Self> { ... }
}

// 5. Trait implementation
#[async_trait]
impl Source/Sink/Transform for Xxx { ... }
```

## Error Handling

Use factory methods from `crate::error::Error`:

```rust
Error::config("message")     // Configuration errors
Error::source("message")     // Source execution errors
Error::sink("message")       // Sink execution errors
Error::transform("message")  // Transform processing errors
```

## Testing

```bash
cargo test --all-features              # Full test suite
cargo test --lib                       # Unit tests only
cargo test --test http_to_file_test    # Single integration test
```

Integration tests are in `tests/`, using:

- `wiremock` for HTTP mocking
- `tempfile` for isolated file operations
- `common.rs` for shared test utilities
