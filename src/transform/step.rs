//! Step trait for transform pipeline stages
//!
//! A Step represents a single processing stage within a multi-step transform.
//! Each step receives messages, processes them, and outputs zero or one message.

use crate::common::message::Message;
use crate::error::Result;

/// Step processes messages within a transform pipeline.
///
/// Unlike `Transform` which is an async trait, `Step` is synchronous because
/// steps are composed within a pipeline and executed sequentially.
///
/// Each step receives one message and emits zero or one message.
/// For steps that can emit multiple messages, see [`MultiStep`].
pub trait Step: Send + Sync {
    /// Step type name for logging and debugging
    fn step_type(&self) -> &'static str;

    /// Process a single message through this step.
    ///
    /// Returns:
    /// - `Ok(Some(msg))` - message passes through (possibly transformed)
    /// - `Ok(None)` - message is filtered out
    /// - `Err(e)` - processing error
    fn process(&self, msg: Message) -> Result<Option<Message>>;
}

/// MultiStep processes messages and can emit multiple outputs.
///
/// This trait extends the pipeline model to support 1→N message transformations
/// like splitting arrays into individual messages.
///
/// A blanket implementation is provided for all [`Step`] types, allowing
/// existing steps to work seamlessly in MultiStep-aware pipelines.
pub trait MultiStep: Send + Sync {
    /// Step type name for logging and debugging
    fn step_type(&self) -> &'static str;

    /// Process a single message through this step.
    ///
    /// Returns:
    /// - `Ok(vec![...])` - emit zero or more messages
    /// - `Err(e)` - processing error
    fn process(&self, msg: Message) -> Result<Vec<Message>>;
}

/// Blanket implementation: every Step is also a MultiStep.
///
/// This allows existing Step implementations to work in MultiStep-aware pipelines
/// without modification.
impl<T: Step> MultiStep for T {
    fn step_type(&self) -> &'static str {
        Step::step_type(self)
    }

    fn process(&self, msg: Message) -> Result<Vec<Message>> {
        match Step::process(self, msg)? {
            Some(m) => Ok(vec![m]),
            None => Ok(vec![]),
        }
    }
}
