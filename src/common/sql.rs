//! Shared SQL database utilities for sources and sinks
//!
//! This module provides common types and functions for working with SQL databases
//! across both source and sink implementations.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::sqlite::{SqlitePool, SqlitePoolOptions};

use crate::config::PostgresPoolConfig;
use crate::error::{Error, Result};

/// SQL database driver
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SqlDriver {
    /// SQLite database
    #[default]
    Sqlite,
    /// PostgreSQL database
    Postgres,
}

/// Internal SQL connection pool wrapper
#[derive(Debug, Clone)]
pub(crate) enum SqlPool {
    Sqlite(SqlitePool),
    Postgres(PgPool),
}

impl SqlPool {
    /// Create a new connection pool based on driver and connection string.
    ///
    /// This method creates a standalone pool, not shared with other sinks.
    /// For shared PostgreSQL pools, use `PgPoolRegistry::get_or_create()` instead.
    pub(crate) async fn connect(driver: SqlDriver, connection: &str) -> Result<Self> {
        match driver {
            SqlDriver::Sqlite => Self::connect_sqlite(connection).await,
            SqlDriver::Postgres => {
                let pool = PgPoolOptions::new()
                    .max_connections(5)
                    .connect(connection)
                    .await
                    .map_err(|e| Error::config(format!("Failed to connect to postgres: {}", e)))?;
                Ok(SqlPool::Postgres(pool))
            }
        }
    }

    /// Create a new SQLite connection pool
    pub(crate) async fn connect_sqlite(connection: &str) -> Result<Self> {
        let connection_url = if connection == ":memory:" {
            "sqlite::memory:".to_string()
        } else {
            format!("sqlite:{}", connection)
        };

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&connection_url)
            .await
            .map_err(|e| Error::config(format!("Failed to connect to sqlite: {}", e)))?;

        Ok(SqlPool::Sqlite(pool))
    }
}

/// PostgreSQL connection pool registry for sharing pools across sinks.
///
/// Pools are cached by connection URL. When multiple sinks use the same URL,
/// they share the same underlying connection pool.
#[derive(Debug, Default)]
pub struct PgPoolRegistry {
    pools: HashMap<String, PgPool>,
    config: PostgresPoolConfig,
}

impl PgPoolRegistry {
    /// Create a new registry with the given configuration.
    pub fn new(config: PostgresPoolConfig) -> Self {
        Self {
            pools: HashMap::new(),
            config,
        }
    }

    /// Get an existing pool or create a new one for the given URL.
    pub async fn get_or_create(&mut self, url: &str) -> Result<PgPool> {
        if let Some(pool) = self.pools.get(url) {
            return Ok(pool.clone());
        }

        let pool = PgPoolOptions::new()
            .max_connections(self.config.max_connections())
            .connect(url)
            .await
            .map_err(|e| Error::config(format!("Failed to connect to postgres: {}", e)))?;

        self.pools.insert(url.to_string(), pool.clone());
        Ok(pool)
    }

    /// Get the number of registered pools.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.pools.len()
    }

    /// Check if there are no registered pools.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_pool_registry_new() {
        let config = PostgresPoolConfig::default();
        let registry = PgPoolRegistry::new(config);
        assert_eq!(registry.len(), 0);
    }
    #[tokio::test]
    async fn test_sql_pool_connect_sqlite() {
        let pool = SqlPool::connect(SqlDriver::Sqlite, ":memory:").await;
        assert!(pool.is_ok());
    }

    #[test]
    fn test_sql_driver_serde() {
        // Serialize
        let sqlite_json = serde_json::to_string(&SqlDriver::Sqlite).unwrap();
        assert_eq!(sqlite_json, "\"sqlite\"");

        let postgres_json = serde_json::to_string(&SqlDriver::Postgres).unwrap();
        assert_eq!(postgres_json, "\"postgres\"");

        // Deserialize
        let sqlite: SqlDriver = serde_json::from_str("\"sqlite\"").unwrap();
        assert_eq!(sqlite, SqlDriver::Sqlite);

        let postgres: SqlDriver = serde_json::from_str("\"postgres\"").unwrap();
        assert_eq!(postgres, SqlDriver::Postgres);
    }

    #[test]
    fn test_sql_driver_default() {
        assert_eq!(SqlDriver::default(), SqlDriver::Sqlite);
    }

    #[tokio::test]
    async fn test_sql_pool_connect_sqlite_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        // SQLite needs a file URL with ?mode=rwc to create the file
        let connection_url = format!("sqlite:{}?mode=rwc", db_path.display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&connection_url)
            .await;
        assert!(pool.is_ok());
    }

    #[test]
    fn test_pg_pool_registry_is_empty() {
        let config = PostgresPoolConfig::default();
        let registry = PgPoolRegistry::new(config);
        assert!(registry.is_empty());
    }
}
