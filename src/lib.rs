//! pipeflow - A lightweight, configuration-driven data pipeline framework
//!
//! # Overview
//!
//! pipeflow follows the classic ETL pattern:
//!
//! ```text
//! Source → Transform → Sink
//! ```
//!
//! Pipelines are defined in YAML configuration files, requiring no code to set up
//! common data processing workflows.
//!
//! # Quick Start
//!
//! ```yaml
//! # pipeline.yaml
//!
//! sources:
//!   - id: api_poller
//!     type: http_client
//!     config:
//!       url: "https://api.example.com/data"
//!       interval: "1m" # supports "30s", "5m", "1h 30m", etc.
//!
//! transforms:
//!   - id: mapper
//!     type: remap
//!     inputs:
//!       - api_poller
//!     config:
//!       mappings:
//!         price: "$.data.price"
//!
//! sinks:
//!   - id: db_writer
//!     type: database
//!     inputs:
//!       - mapper
//!     config:
//!       connection: "${DATABASE_URL}"
//!       table: metrics
//! ```
//!
//! # Features
//!
//! - **Configuration-driven**: Define pipelines in YAML
//! - **Built-in DLQ**: Dead Letter Queue for error handling
//! - **Backpressure**: Bounded channels with configurable strategies
//! - **Disk Buffer**: JSONL-based persistence for reliable delivery
//! - **Fan-out**: One source/transform can feed multiple downstream nodes

#![warn(missing_docs)]
#![warn(clippy::all)]
#![deny(unsafe_code)]

pub mod buffer;

pub mod config;
pub mod engine;
pub mod error;
pub mod message;
pub mod sink;
pub mod source;
pub mod transform;

// Re-exports
pub use error::{Error, Result};
pub use message::{DeadLetter, Message, MessageMeta};

/// Prelude module for convenient imports
pub mod prelude {
    pub use crate::config::Config;
    pub use crate::engine::Engine;
    pub use crate::error::{Error, Result};
    pub use crate::message::{DeadLetter, Message, MessageMeta};
    pub use crate::sink::Sink;
    pub use crate::source::Source;
    pub use crate::transform::Transform;
}
