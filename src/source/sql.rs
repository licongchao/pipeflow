//! SQL source for polling rows from SQLite or PostgreSQL
//!
//! Executes a query on a configurable interval or cron schedule and emits each row as a JSON object.
//!
//! # Features
//!
//! - **Multi-database support**: SQLite and PostgreSQL
//! - **Flexible scheduling**: Interval-based (`interval`) or cron-based (`schedule`)
//! - **Automatic type mapping**: Converts database types to JSON values
//!
//! # Supported PostgreSQL Column Types
//!
//! | PostgreSQL Type | JSON Value |
//! |-----------------|------------|
//! | `BOOL` | `true` / `false` |
//! | `INT2`, `INT4`, `INT8` | Number (integer) |
//! | `FLOAT4`, `FLOAT8` | Number (float) |
//! | `TEXT`, `VARCHAR`, `BPCHAR` | String |
//! | `JSON`, `JSONB` | Nested JSON value |
//! | `UUID` | String (hyphenated format) |
//! | `BYTEA` | String (hex-encoded, e.g., `0xdeadbeef`) |
//! | Other types | String (text format) or hex (binary) |
//!
//! # Example Configuration
//!
//! ```yaml
//! sources:
//!   - id: db_poller
//!     type: sql
//!     config:
//!       driver: sqlite
//!       connection: "data/events.db"
//!       query: "SELECT id, name, created_at FROM events WHERE processed = 0"
//!       interval: "30s"
//!
//!   - id: postgres_poller
//!     type: sql
//!     config:
//!       driver: postgres
//!       connection: "postgres://user:pass@localhost/mydb"
//!       query: "SELECT * FROM metrics ORDER BY timestamp DESC LIMIT 100"
//!       schedule: "0 */5 * * * *"  # Every 5 minutes
//! ```

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Local;
use cron::Schedule;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::postgres::{PgPool, PgRow, PgValueFormat};
use sqlx::sqlite::{SqlitePool, SqliteRow};
use sqlx::types::Json;
use sqlx::{Column, Row, TypeInfo, ValueRef};
use tokio::sync::broadcast;
use tracing::debug;
use uuid::Uuid;

use crate::common::message::{Message, SharedMessage};
use crate::common::sql::SqlPool;
use crate::error::{Error, Result};
use crate::source::{MessageSender, Source};

// Re-export SqlDriver for public API
pub use crate::common::sql::SqlDriver;

/// Configuration for SQL source
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlSourceConfig {
    /// Database driver: sqlite | postgres
    #[serde(default)]
    pub driver: SqlDriver,
    /// Connection string
    /// - SQLite: file path (e.g., "data.db" or ":memory:")
    /// - PostgreSQL: connection string (e.g., "postgres://user:pass@host/db")
    pub connection: String,
    /// Query to execute each interval
    pub query: String,
    /// Polling interval (e.g., "30s", "5m", "1h")
    #[serde(default = "default_interval", with = "humantime_serde")]
    pub interval: Duration,
    /// Cron schedule for timed runs (e.g., "0 0 * * *" for daily midnight)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
}

fn default_interval() -> Duration {
    Duration::from_secs(60)
}

impl Default for SqlSourceConfig {
    fn default() -> Self {
        Self {
            driver: SqlDriver::Sqlite,
            connection: String::new(),
            query: String::new(),
            interval: Duration::from_secs(60),
            schedule: None,
        }
    }
}

impl SqlSourceConfig {
    fn validate(&mut self) -> Result<()> {
        if self.connection.trim().is_empty() {
            return Err(Error::config("sql source requires 'connection'"));
        }
        self.query = self.query.trim().to_string();
        if self.query.is_empty() {
            return Err(Error::config("sql source requires non-empty 'query'"));
        }
        if self.schedule.is_none() && self.interval.is_zero() {
            return Err(Error::config("sql source requires 'interval' to be > 0"));
        }
        Ok(())
    }

    fn parse_schedule(&self) -> Result<Option<Schedule>> {
        let Some(ref schedule) = self.schedule else {
            return Ok(None);
        };
        let normalized = normalize_schedule(schedule);
        Schedule::from_str(&normalized)
            .map(Some)
            .map_err(|e| Error::config(format!("sql source has invalid 'schedule': {}", e)))
    }
}

fn normalize_schedule(schedule: &str) -> String {
    if schedule.split_whitespace().count() == 5 {
        format!("0 {}", schedule)
    } else {
        schedule.to_string()
    }
}

/// SQL source that polls a database and emits rows as JSON
#[derive(Debug)]
pub struct SqlSource {
    id: String,
    config: SqlSourceConfig,
    schedule: Option<Schedule>,
}

impl SqlSource {
    /// Create a new SQL source
    pub fn new(id: impl Into<String>, config: SqlSourceConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        config.validate()?;
        let schedule = config.parse_schedule()?;

        Ok(Self {
            id,
            config,
            schedule,
        })
    }

    async fn connect(&self) -> Result<SqlPool> {
        SqlPool::connect(self.config.driver, &self.config.connection).await
    }

    async fn poll_and_send(&self, pool: &SqlPool, sender: &MessageSender) -> bool {
        let result = match pool {
            SqlPool::Sqlite(pool) => self.fetch_rows_sqlite(pool, sender).await,
            SqlPool::Postgres(pool) => self.fetch_rows_postgres(pool, sender).await,
        };

        match result {
            Ok(PollStatus::Continue) => true,
            Ok(PollStatus::Stop) => false,
            Err(e) => {
                tracing::warn!(source_id = %self.id, error = %e, "SQL query failed, will retry on next interval");
                true
            }
        }
    }

    async fn fetch_rows_sqlite(
        &self,
        pool: &SqlitePool,
        sender: &MessageSender,
    ) -> Result<PollStatus> {
        tracing::debug!(
            source_id = %self.id,
            driver = "sqlite",
            query = %self.config.query.chars().take(100).collect::<String>(),
            "Executing SQL query"
        );

        let mut rows = sqlx::query(&self.config.query).fetch(pool);
        let mut row_count = 0;

        while let Some(row) = rows.try_next().await.map_err(|e| {
            Error::source(format!(
                "SQLite query failed: {} (query: {})",
                e,
                self.config.query.chars().take(200).collect::<String>()
            ))
        })? {
            let payload = sqlite_row_to_json(&row);
            if !self.send_payload(sender, payload) {
                return Ok(PollStatus::Stop);
            }
            row_count += 1;
        }

        tracing::debug!(source_id = %self.id, row_count, "SQL query completed");
        Ok(PollStatus::Continue)
    }

    async fn fetch_rows_postgres(
        &self,
        pool: &PgPool,
        sender: &MessageSender,
    ) -> Result<PollStatus> {
        tracing::debug!(
            source_id = %self.id,
            driver = "postgres",
            query = %self.config.query.chars().take(100).collect::<String>(),
            "Executing SQL query"
        );

        let mut rows = sqlx::query(&self.config.query).fetch(pool);
        let mut row_count = 0;

        while let Some(row) = rows.try_next().await.map_err(|e| {
            Error::source(format!(
                "Postgres query failed: {} (query: {})",
                e,
                self.config.query.chars().take(200).collect::<String>()
            ))
        })? {
            let payload = postgres_row_to_json(&row);
            if !self.send_payload(sender, payload) {
                return Ok(PollStatus::Stop);
            }
            row_count += 1;
        }

        tracing::debug!(source_id = %self.id, row_count, "SQL query completed");
        Ok(PollStatus::Continue)
    }

    fn send_payload(&self, sender: &MessageSender, payload: Value) -> bool {
        let message: SharedMessage = Arc::new(Message::new(&self.id, payload));
        if sender.send(message).is_err() {
            debug!(source_id = %self.id, "No active subscribers, stopping source");
            return false;
        }
        true
    }
}

#[async_trait]
impl Source for SqlSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(
        &self,
        sender: MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        tracing::info!(
            source_id = %self.id,
            interval = ?self.config.interval,
            schedule = ?self.config.schedule,
            "SQL source started"
        );

        let pool = self.connect().await?;

        if let Some(ref schedule) = self.schedule {
            loop {
                let now = Local::now();
                let next = schedule
                    .upcoming(Local)
                    .next()
                    .ok_or_else(|| Error::source("SQL schedule produced no future dates"))?;
                let delay = (next - now)
                    .to_std()
                    .map_err(|e| Error::source(format!("SQL schedule delay error: {}", e)))?;

                tracing::debug!(
                    source_id = %self.id,
                    next_run = %next,
                    delay = ?delay,
                    "SQL source scheduled run"
                );

                tokio::select! {
                    biased;

                    _ = shutdown.recv() => {
                        tracing::info!(source_id = %self.id, "SQL source shutting down");
                        break;
                    }

                    _ = tokio::time::sleep(delay) => {
                        if !self.poll_and_send(&pool, &sender).await {
                            break;
                        }
                    }
                }
            }

            return Ok(());
        }

        // Perform immediate first poll before entering the interval loop
        if !self.poll_and_send(&pool, &sender).await {
            return Ok(());
        }

        let mut interval = tokio::time::interval(self.config.interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;

        loop {
            tokio::select! {
                biased;

                _ = shutdown.recv() => {
                    tracing::info!(source_id = %self.id, "SQL source shutting down");
                    break;
                }

                _ = interval.tick() => {
                    if !self.poll_and_send(&pool, &sender).await {
                        break;
                    }
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollStatus {
    Continue,
    Stop,
}

fn sqlite_row_to_json(row: &SqliteRow) -> Value {
    let mut map = Map::new();
    for (idx, col) in row.columns().iter().enumerate() {
        let value = sqlite_column_value(row, idx);
        map.insert(col.name().to_string(), value);
    }
    Value::Object(map)
}

fn sqlite_column_value(row: &SqliteRow, idx: usize) -> Value {
    let raw = match row.try_get_raw(idx) {
        Ok(raw) => raw,
        Err(e) => {
            debug!(error = %e, "Failed to read SQLite column value");
            return Value::Null;
        }
    };

    if raw.is_null() {
        return Value::Null;
    }

    let type_name = row.column(idx).type_info().name().to_ascii_uppercase();

    match type_name.as_str() {
        "BOOLEAN" => {
            if let Ok(val) = row.try_get::<bool, _>(idx) {
                return Value::from(val);
            }
        }
        "INTEGER" => {
            if let Ok(val) = row.try_get::<i64, _>(idx) {
                return Value::from(val);
            }
        }
        "REAL" => {
            if let Ok(val) = row.try_get::<f64, _>(idx) {
                return value_from_f64(val);
            }
        }
        "TEXT" | "DATE" | "TIME" | "DATETIME" => {
            if let Ok(val) = row.try_get::<String, _>(idx) {
                return Value::from(val);
            }
        }
        "BLOB" => {
            if let Ok(val) = row.try_get::<Vec<u8>, _>(idx) {
                return Value::String(hex_string(&val));
            }
        }
        _ => {}
    }

    if let Ok(val) = row.try_get::<i64, _>(idx) {
        return Value::from(val);
    }
    if let Ok(val) = row.try_get::<f64, _>(idx) {
        return value_from_f64(val);
    }
    if let Ok(val) = row.try_get::<bool, _>(idx) {
        return Value::from(val);
    }
    if let Ok(val) = row.try_get::<String, _>(idx) {
        return Value::from(val);
    }
    if let Ok(val) = row.try_get::<Vec<u8>, _>(idx) {
        return Value::String(hex_string(&val));
    }

    Value::Null
}

fn postgres_row_to_json(row: &PgRow) -> Value {
    let mut map = Map::new();
    for (idx, col) in row.columns().iter().enumerate() {
        let value = postgres_column_value(row, idx);
        map.insert(col.name().to_string(), value);
    }
    Value::Object(map)
}

fn postgres_column_value(row: &PgRow, idx: usize) -> Value {
    let raw = match row.try_get_raw(idx) {
        Ok(raw) => raw,
        Err(e) => {
            debug!(error = %e, "Failed to read Postgres column value");
            return Value::Null;
        }
    };

    if raw.is_null() {
        return Value::Null;
    }

    let type_name = row.column(idx).type_info().name().to_ascii_uppercase();

    match type_name.as_str() {
        "BOOL" => {
            if let Ok(val) = row.try_get::<bool, _>(idx) {
                return Value::from(val);
            }
        }
        "INT2" => {
            if let Ok(val) = row.try_get::<i16, _>(idx) {
                return Value::from(i64::from(val));
            }
        }
        "INT4" => {
            if let Ok(val) = row.try_get::<i32, _>(idx) {
                return Value::from(i64::from(val));
            }
        }
        "INT8" => {
            if let Ok(val) = row.try_get::<i64, _>(idx) {
                return Value::from(val);
            }
        }
        "FLOAT4" => {
            if let Ok(val) = row.try_get::<f32, _>(idx) {
                return value_from_f64(f64::from(val));
            }
        }
        "FLOAT8" => {
            if let Ok(val) = row.try_get::<f64, _>(idx) {
                return value_from_f64(val);
            }
        }
        "JSON" | "JSONB" => {
            if let Ok(val) = row.try_get::<Json<Value>, _>(idx) {
                return val.0;
            }
        }
        "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" | "CITEXT" => {
            if let Ok(val) = row.try_get::<String, _>(idx) {
                return Value::from(val);
            }
        }
        "UUID" => {
            if let Some(val) = decode_uuid_value(&raw) {
                return val;
            }
        }
        "BYTEA" => {
            if let Ok(val) = row.try_get::<Vec<u8>, _>(idx) {
                return Value::String(hex_string(&val));
            }
        }
        _ => {}
    }

    decode_raw_pg_value(&raw)
}

fn decode_uuid_value(raw: &sqlx::postgres::PgValueRef<'_>) -> Option<Value> {
    if let Ok(bytes) = raw.as_bytes()
        && bytes.len() == 16
        && let Ok(uuid) = Uuid::from_slice(bytes)
    {
        return Some(Value::String(uuid.to_string()));
    }

    raw.as_str()
        .ok()
        .map(|text| Value::String(text.to_string()))
}

fn decode_raw_pg_value(raw: &sqlx::postgres::PgValueRef<'_>) -> Value {
    match raw.format() {
        PgValueFormat::Text => raw
            .as_str()
            .map(|text| Value::String(text.to_string()))
            .unwrap_or(Value::Null),
        PgValueFormat::Binary => raw
            .as_bytes()
            .map(|bytes| Value::String(hex_string(bytes)))
            .unwrap_or(Value::Null),
    }
}

fn value_from_f64(value: f64) -> Value {
    serde_json::Number::from_f64(value)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

fn hex_string(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_validation() {
        let mut config = SqlSourceConfig::default();
        assert!(config.validate().is_err());

        let mut config = SqlSourceConfig {
            connection: "db.sqlite".to_string(),
            query: "SELECT 1".to_string(),
            interval: Duration::from_secs(1),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_validation_with_schedule() {
        let mut config = SqlSourceConfig {
            connection: "db.sqlite".to_string(),
            query: "SELECT 1".to_string(),
            interval: Duration::ZERO,
            schedule: Some("0 0 * * *".to_string()),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_validation_rejects_invalid_schedule() {
        let config = SqlSourceConfig {
            connection: "db.sqlite".to_string(),
            query: "SELECT 1".to_string(),
            schedule: Some("bad-cron".to_string()),
            ..Default::default()
        };
        let result = SqlSource::new("test", config);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("schedule"));
    }

    #[test]
    fn test_config_validation_rejects_empty_connection() {
        let mut config = SqlSourceConfig {
            connection: "  ".to_string(),
            query: "SELECT 1".to_string(),
            ..Default::default()
        };
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("connection"));
    }

    #[test]
    fn test_config_validation_rejects_empty_query() {
        let mut config = SqlSourceConfig {
            connection: "db.sqlite".to_string(),
            query: "   ".to_string(),
            ..Default::default()
        };
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("query"));
    }

    #[test]
    fn test_normalize_schedule_adds_seconds() {
        // 5-part cron should get "0 " prefix
        let result = normalize_schedule("0 * * * *");
        assert_eq!(result, "0 0 * * * *");

        // 6-part cron should remain unchanged
        let result = normalize_schedule("30 0 * * * *");
        assert_eq!(result, "30 0 * * * *");
    }

    #[test]
    fn test_config_validation_rejects_zero_interval_without_schedule() {
        let mut config = SqlSourceConfig {
            connection: "db.sqlite".to_string(),
            query: "SELECT 1".to_string(),
            interval: Duration::ZERO,
            schedule: None,
            ..Default::default()
        };
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("interval"));
    }
    #[tokio::test]
    async fn test_sqlite_type_conversion() {
        // Setup in-memory DB
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();

        // Create table with types
        sqlx::query(
            "CREATE TABLE test_types (
            t_text TEXT,
            t_int INTEGER,
            t_real REAL,
            t_bool BOOLEAN,
            t_blob BLOB
        )",
        )
        .execute(&pool)
        .await
        .unwrap();

        // Insert data
        sqlx::query("INSERT INTO test_types VALUES (?, ?, ?, ?, ?)")
            .bind("hello")
            .bind(42)
            .bind(std::f64::consts::PI)
            .bind(true)
            .bind(vec![0xDE, 0xAD, 0xBE, 0xEF])
            .execute(&pool)
            .await
            .unwrap();

        // Query row
        let row = sqlx::query("SELECT * FROM test_types")
            .fetch_one(&pool)
            .await
            .unwrap();

        // Convert to JSON
        let json = sqlite_row_to_json(&row);
        let obj = json.as_object().unwrap();

        assert_eq!(obj["t_text"], Value::String("hello".to_string()));
        assert_eq!(obj["t_int"], Value::Number(42.into()));
        assert_eq!(obj["t_real"], value_from_f64(std::f64::consts::PI));
        assert_eq!(obj["t_bool"], Value::Bool(true));
        assert_eq!(obj["t_blob"], Value::String("0xdeadbeef".to_string()));
    }

    #[test]
    fn test_value_from_f64_finite() {
        // Normal values
        let result = value_from_f64(2.5);
        assert!(result.is_number());

        let result = value_from_f64(0.0);
        assert!(result.is_number());

        let result = value_from_f64(-100.5);
        assert!(result.is_number());
    }

    #[test]
    fn test_value_from_f64_non_finite() {
        // NaN returns Null
        let result = value_from_f64(f64::NAN);
        assert!(result.is_null());

        // Infinity returns Null
        let result = value_from_f64(f64::INFINITY);
        assert!(result.is_null());

        // Negative infinity returns Null
        let result = value_from_f64(f64::NEG_INFINITY);
        assert!(result.is_null());
    }

    #[test]
    fn test_hex_string() {
        // Empty bytes
        let result = hex_string(&[]);
        assert_eq!(result, "0x");

        // Single byte
        let result = hex_string(&[0xAB]);
        assert_eq!(result, "0xab");

        // Multiple bytes
        let result = hex_string(&[0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(result, "0xdeadbeef");

        // All zeros
        let result = hex_string(&[0x00, 0x00]);
        assert_eq!(result, "0x0000");
    }

    #[tokio::test]
    async fn test_sqlite_null_handling() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();

        sqlx::query("CREATE TABLE test_null (val TEXT)")
            .execute(&pool)
            .await
            .unwrap();

        sqlx::query("INSERT INTO test_null VALUES (NULL)")
            .execute(&pool)
            .await
            .unwrap();

        let row = sqlx::query("SELECT * FROM test_null")
            .fetch_one(&pool)
            .await
            .unwrap();

        let json = sqlite_row_to_json(&row);
        let obj = json.as_object().unwrap();

        assert!(obj["val"].is_null());
    }

    #[tokio::test]
    async fn test_sqlite_date_time_handling() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();

        sqlx::query("CREATE TABLE test_dates (d DATE, t TIME, dt DATETIME)")
            .execute(&pool)
            .await
            .unwrap();

        sqlx::query(
            "INSERT INTO test_dates VALUES ('2024-01-15', '10:30:00', '2024-01-15 10:30:00')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let row = sqlx::query("SELECT * FROM test_dates")
            .fetch_one(&pool)
            .await
            .unwrap();

        let json = sqlite_row_to_json(&row);
        let obj = json.as_object().unwrap();

        assert!(obj["d"].is_string());
        assert!(obj["t"].is_string());
        assert!(obj["dt"].is_string());
    }
}
