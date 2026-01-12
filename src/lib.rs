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
//!       config:
//!         url: "https://httpbin.org/json"
//!         interval: "10s" # supports "30s", "5m", "1h 30m", etc.
//!
//!   transforms:
//!     - id: pass_through
//!       inputs: [api_poller]
//!       outputs: [console_out]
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
//! - **Bounded fan-out buffers**: `tokio::sync::broadcast` with configurable capacity (slow consumers may lag and drop messages)
//! - **Fan-out**: One source/transform can feed multiple downstream nodes

#![warn(missing_docs)]
#![warn(clippy::all)]
#![deny(unsafe_code)]

pub mod config;
pub mod engine;
pub mod error;
#[cfg(any(feature = "http-client", feature = "http-server"))]
pub mod http;
pub mod message;
pub mod sink;
pub mod source;
#[cfg(feature = "database")]
pub(crate) mod sql_common;
pub mod transform;

// Re-exports
pub use engine::{MetricsSnapshot, PipelineMetrics};
pub use error::{Error, Result};
pub use message::{Message, MessageMeta, NodeType, SharedMessage};

/// Prelude module for convenient imports
pub mod prelude {
    pub use crate::config::Config;
    pub use crate::engine::{Engine, MetricsSnapshot, PipelineMetrics};
    pub use crate::error::{Error, Result};
    pub use crate::message::{Message, MessageMeta, NodeType, SharedMessage};
    pub use crate::sink::Sink;
    pub use crate::source::Source;
    pub use crate::transform::Transform;
}
