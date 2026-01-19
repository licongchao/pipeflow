//! Common types and utilities shared across pipeline components
//!
//! This module consolidates shared functionality used by source, sink, transform,
//! and engine modules to avoid circular dependencies and improve code organization.

#[cfg(any(feature = "http-client", feature = "http-server"))]
pub mod http;
pub mod message;
pub mod retry;
#[cfg(feature = "database")]
pub(crate) mod sql;
pub mod types;

#[cfg(feature = "database")]
pub use sql::PgPoolRegistry;
