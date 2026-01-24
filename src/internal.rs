//! Internal channel identifiers.

/// Internal channel ID for audit records.
pub const INTERNAL_AUDIT_ID: &str = "internal::audit";
/// Internal channel ID for events.
pub const INTERNAL_EVENT_ID: &str = "internal::event";
/// Internal channel ID for notify messages.
pub const INTERNAL_NOTIFY_ID: &str = "internal::notify";
/// Internal channel ID for metrics.
pub const INTERNAL_METRIC_ID: &str = "internal::metric";
/// Internal channel ID for DLQ messages.
pub const INTERNAL_DLQ_ID: &str = "internal::dlq";

/// All valid internal channel IDs.
pub const VALID_INTERNAL_IDS: &[&str] = &[
    INTERNAL_AUDIT_ID,
    INTERNAL_EVENT_ID,
    INTERNAL_NOTIFY_ID,
    INTERNAL_METRIC_ID,
    INTERNAL_DLQ_ID,
];

/// Check if an ID is a valid internal channel ID.
pub fn is_valid_internal_id(id: &str) -> bool {
    VALID_INTERNAL_IDS.contains(&id)
}
