use std::path::PathBuf;
use std::time::Instant;

use tokio::fs::OpenOptions;
use tokio::io::{AsyncWriteExt, BufWriter};

use crate::error::{Error, Result};

#[derive(Debug, Clone)]
pub struct RotationConfig {
    pub max_size_bytes: Option<u64>,
    pub max_age_seconds: Option<u64>,
}

pub struct RotatingFileWriter {
    id: String,
    path: PathBuf,
    writer: BufWriter<tokio::fs::File>,
    current_size: u64,
    last_rotation: Instant,
    rotation: Option<RotationConfig>,
}

impl RotatingFileWriter {
    pub fn new(
        id: impl Into<String>,
        path: PathBuf,
        file: tokio::fs::File,
        rotation: Option<RotationConfig>,
        initial_size: u64,
    ) -> Self {
        Self {
            id: id.into(),
            path,
            writer: BufWriter::new(file),
            current_size: initial_size,
            last_rotation: Instant::now(),
            rotation,
        }
    }

    pub async fn rotate_if_needed(&mut self) -> Result<bool> {
        let Some(rotation) = &self.rotation else {
            return Ok(false);
        };

        let now = Instant::now();
        let mut should_rotate = false;

        if let Some(max_size) = rotation.max_size_bytes
            && self.current_size >= max_size
        {
            tracing::info!(
                sink_id = %self.id,
                current_size = self.current_size,
                max_size,
                "Rotating file due to size"
            );
            should_rotate = true;
        }

        if !should_rotate
            && let Some(max_age) = rotation.max_age_seconds
            && now.duration_since(self.last_rotation).as_secs() >= max_age
        {
            tracing::info!(
                sink_id = %self.id,
                age = ?now.duration_since(self.last_rotation),
                max_age,
                "Rotating file due to age"
            );
            should_rotate = true;
        }

        if !should_rotate {
            return Ok(false);
        }

        self.writer
            .flush()
            .await
            .map_err(|e| Error::sink(format!("Failed to flush before rotation: {}", e)))?;

        let timestamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
        let new_name = format!(
            "{}.{}-{}",
            self.path.to_string_lossy(),
            timestamp,
            uuid::Uuid::now_v7()
        );
        let new_path = PathBuf::from(&new_name);

        tokio::fs::rename(&self.path, &new_path)
            .await
            .map_err(|e| Error::sink(format!("Failed to rename rotated file: {}", e)))?;

        tracing::info!(
            sink_id = %self.id,
            old = ?self.path,
            new = ?new_path,
            "Rotated file"
        );

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)
            .await
            .map_err(|e| Error::sink(format!("Failed to open new file after rotation: {}", e)))?;

        self.writer = BufWriter::new(file);
        self.current_size = 0;
        self.last_rotation = now;

        Ok(true)
    }

    pub async fn write_line(&mut self, line: &str) -> Result<()> {
        self.writer
            .write_all(line.as_bytes())
            .await
            .map_err(|e| Error::sink(format!("Failed to write to file: {}", e)))?;
        self.writer
            .write_all(b"\n")
            .await
            .map_err(|e| Error::sink(format!("Failed to write newline: {}", e)))?;
        self.writer
            .flush()
            .await
            .map_err(|e| Error::sink(format!("Failed to flush file: {}", e)))?;

        self.current_size += line.len() as u64 + 1;
        Ok(())
    }
}
