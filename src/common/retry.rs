//! Shared retry configuration and helpers.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

// Retry configuration defaults
fn default_max_retries() -> u32 {
    3
}
fn default_initial_delay() -> Duration {
    Duration::from_secs(1)
}
fn default_max_delay() -> Duration {
    Duration::from_secs(30)
}
fn default_backoff_factor() -> f64 {
    2.0
}

/// Configuration for retry behavior with exponential backoff.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryConfig {
    /// Maximum number of retry attempts (default: 3)
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Initial delay before first retry (default: 1s)
    #[serde(default = "default_initial_delay", with = "humantime_serde")]
    pub initial_delay: Duration,
    /// Maximum delay between retries (default: 30s)
    #[serde(default = "default_max_delay", with = "humantime_serde")]
    pub max_delay: Duration,
    /// Backoff multiplier for exponential growth (default: 2.0)
    #[serde(default = "default_backoff_factor")]
    pub backoff_factor: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: default_max_retries(),
            initial_delay: default_initial_delay(),
            max_delay: default_max_delay(),
            backoff_factor: default_backoff_factor(),
        }
    }
}

impl RetryConfig {
    /// Validate retry configuration parameters.
    pub fn validate(&self) -> Result<()> {
        if self.initial_delay.is_zero() {
            return Err(Error::config("retry initial_delay must be greater than 0"));
        }
        if self.max_delay.is_zero() {
            return Err(Error::config("retry max_delay must be greater than 0"));
        }
        if self.max_delay < self.initial_delay {
            return Err(Error::config("retry max_delay must be >= initial_delay"));
        }
        if self.backoff_factor < 1.0 {
            return Err(Error::config("retry backoff_factor must be >= 1.0"));
        }
        Ok(())
    }

    /// Calculate delay for a given retry attempt (0-indexed).
    ///
    /// Formula: min(initial_delay × backoff_factor^attempt, max_delay).
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let multiplier = self.backoff_factor.powi(attempt as i32);
        let delay_secs = self.initial_delay.as_secs_f64() * multiplier;
        let max_secs = self.max_delay.as_secs_f64();
        Duration::from_secs_f64(delay_secs.min(max_secs))
    }
}
