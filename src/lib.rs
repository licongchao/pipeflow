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
//! pipeline:
//!   sources:
//!     - id: api_poller
//!       type: http_client
//!       to: [pass_through]
//!       config:
//!         urls:
//!           - name: "default"
//!             url: "https://httpbin.org/json"
//!         interval: "10s" # supports "30s", "5m", "1h 30m", etc.
//!
//!   transforms:
//!     - id: pass_through
//!       to: [console_out]
//!
//!   sinks:
//!     - id: console_out
//!       type: console
//!       config:
//!         format: pretty
//! ```
//!
//! # Features
//!
//! - **Configuration-driven**: Define pipelines in YAML
//! - **Bounded per-node channels**: `tokio::sync::mpsc` with configurable capacity (slow consumers may drop messages)
//! - **Fan-out**: One source/transform can feed multiple downstream nodes

#![warn(missing_docs)]
#![warn(clippy::all)]
#![deny(unsafe_code)]

#[cfg(feature = "api")]
pub mod api;
pub mod common;
pub mod config;
pub mod engine;
pub mod error;
pub mod internal;
pub mod sink;
pub mod source;
pub mod transform;

// Re-exports
pub use common::message::{Message, MessageMeta, NodeType, SharedMessage};
pub use engine::{MetricsSnapshot, PipelineMetrics};
pub use error::{Error, Result};

/// Prelude module for convenient imports
pub mod prelude {
    pub use crate::common::message::{Message, MessageMeta, NodeType, SharedMessage};
    pub use crate::config::Config;
    pub use crate::engine::{Engine, MetricsSnapshot, PipelineMetrics};
    pub use crate::error::{Error, Result};
    pub use crate::sink::Sink;
    pub use crate::source::Source;
    pub use crate::transform::Transform;
}
