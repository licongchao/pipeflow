//! SQL source for polling rows from SQLite or PostgreSQL
//!
//! Executes a query on an interval and emits each row as a JSON object.

use std::time::Duration;

use async_trait::async_trait;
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

use crate::error::{Error, Result};
use crate::message::{Message, SharedMessage};
use crate::source::Source;
use crate::sql_common::SqlPool;

// Re-export SqlDriver for public API
pub use crate::sql_common::SqlDriver;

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
        if self.interval.is_zero() {
            return Err(Error::config("sql source requires 'interval' to be > 0"));
        }
        Ok(())
    }
}

/// SQL source that polls a database and emits rows as JSON
#[derive(Debug)]
pub struct SqlSource {
    id: String,
    config: SqlSourceConfig,
}

impl SqlSource {
    /// Create a new SQL source
    pub fn new(id: impl Into<String>, config: SqlSourceConfig) -> Result<Self> {
        let id = id.into();
        let mut config = config;
        config.validate()?;

        Ok(Self { id, config })
    }

    async fn connect(&self) -> Result<SqlPool> {
        SqlPool::connect(self.config.driver, &self.config.connection).await
    }

    async fn poll_and_send(
        &self,
        pool: &SqlPool,
        sender: &broadcast::Sender<SharedMessage>,
    ) -> bool {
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
        sender: &broadcast::Sender<SharedMessage>,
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
        sender: &broadcast::Sender<SharedMessage>,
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

    fn send_payload(&self, sender: &broadcast::Sender<SharedMessage>, payload: Value) -> bool {
        let message: SharedMessage = std::sync::Arc::new(Message::new(&self.id, payload));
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
        sender: broadcast::Sender<SharedMessage>,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        tracing::info!(
            source_id = %self.id,
            interval = ?self.config.interval,
            "SQL source started"
        );

        let pool = self.connect().await?;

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

        config.connection = "db.sqlite".to_string();
        config.query = "SELECT 1".to_string();
        config.interval = Duration::from_secs(1);
        assert!(config.validate().is_ok());
    }
}
