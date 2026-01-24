use std::sync::Arc;

use super::*;
use crate::config::{Config, PipelineConfig, SinkConfig, SourceConfig, SystemConfig};
use crate::internal::{
    INTERNAL_AUDIT_ID, INTERNAL_DLQ_ID, INTERNAL_EVENT_ID, INTERNAL_METRIC_ID, INTERNAL_NOTIFY_ID,
};
use tokio::sync::broadcast;

/// Helper to create a minimal valid config for testing
fn minimal_config() -> Config {
    Config {
        system: SystemConfig::default(),
        pipeline: PipelineConfig::default(),
    }
}

fn add_mock_source_config(engine: &mut Engine, id: &str) {
    engine.config.pipeline.sources.push(SourceConfig {
        id: id.to_string(),
        source_type: "mock".to_string(),
        to: vec![INTERNAL_EVENT_ID.to_string()],
        ttl: None,
        config: serde_yaml::Value::Null,
    });
}

// ========== from_config tests ==========

#[test]
fn test_from_config_creates_empty_pipeline() {
    let config = minimal_config();
    let engine = Engine::from_config(config).expect("should create engine");

    assert!(engine.sources.is_empty());
    assert!(engine.transforms.is_empty());
    assert!(engine.sinks.is_empty());
}

#[test]
fn test_from_config_preserves_system_config() {
    let mut config = minimal_config();
    config.system.channel_size = Some(2048);

    let engine = Engine::from_config(config).expect("should create engine");
    assert_eq!(engine.config.system.channel_size(), 2048);
}

// ========== build error handling tests ==========

#[tokio::test]
async fn test_build_unknown_source_type_returns_error() {
    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: test_src
      type: unknown_source_type
      to: [sink1]
  sinks:
    - id: sink1
      type: blackhole
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build().await;

    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("Unknown source type"));
}

#[tokio::test]
async fn test_build_unknown_sink_type_returns_error() {
    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: test_src
      type: http_client
      to: [test_sink]
      config:
        urls:
          - name: "default"
            url: "http://example.com"
        interval: "60s"
  sinks:
    - id: test_sink
      type: unknown_sink_type
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build().await;

    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("Unknown sink type"));
}

// ========== build_sink tests ==========

#[tokio::test]
async fn test_build_blackhole_sink_succeeds() {
    let sink_config = SinkConfig {
        id: "blackhole_test".to_string(),
        sink_type: "blackhole".to_string(),
        channel_size: None,
        config: serde_yaml::Value::Null,
    };
    let system = SystemConfig::default();
    #[cfg(feature = "database")]
    let mut pg_registry = crate::common::PgPoolRegistry::new(system.database.postgres.clone());
    let result = super::build::build_sink(
        &sink_config,
        &system,
        #[cfg(feature = "database")]
        &mut pg_registry,
    )
    .await;

    if let Err(err) = result {
        panic!("build sink failed: {}", err);
    }
    assert_eq!(result.unwrap().id(), "blackhole_test");
}

#[tokio::test]
async fn test_build_console_sink_with_default_config() {
    let sink_config = SinkConfig {
        id: "console_test".to_string(),
        sink_type: "console".to_string(),
        channel_size: None,
        config: serde_yaml::Value::Null,
    };
    let system = SystemConfig::default();
    #[cfg(feature = "database")]
    let mut pg_registry = crate::common::PgPoolRegistry::new(system.database.postgres.clone());
    let result = super::build::build_sink(
        &sink_config,
        &system,
        #[cfg(feature = "database")]
        &mut pg_registry,
    )
    .await;

    if let Err(err) = result {
        panic!("build sink failed: {}", err);
    }
    assert_eq!(result.unwrap().id(), "console_test");
}

#[tokio::test]
async fn test_build_file_sink_requires_path() {
    let sink_config = SinkConfig {
        id: "file_test".to_string(),
        sink_type: "file".to_string(),
        channel_size: None,
        config: serde_yaml::Value::Null,
    };
    let system = SystemConfig::default();
    #[cfg(feature = "database")]
    let mut pg_registry = crate::common::PgPoolRegistry::new(system.database.postgres.clone());
    let result = super::build::build_sink(
        &sink_config,
        &system,
        #[cfg(feature = "database")]
        &mut pg_registry,
    )
    .await;

    assert!(result.is_err(), "File sink should require path config");
}

// ========== create_node_channels tests ==========

#[tokio::test]
async fn test_create_node_channels_includes_internal_channels() {
    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [t1]
      config:
        urls:
          - name: "default"
            url: "http://example.com"
  transforms:
    - id: t1
      to: [sink1]
  sinks:
    - id: sink1
      type: blackhole
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    engine.build().await.unwrap();

    let node_channels = engine.create_node_channels();

    assert!(node_channels.sender("t1").is_some());
    assert!(node_channels.sender("sink1").is_some());
    assert!(node_channels.sender(INTERNAL_AUDIT_ID).is_some());
    assert!(node_channels.sender(INTERNAL_EVENT_ID).is_some());
    assert!(node_channels.sender(INTERNAL_NOTIFY_ID).is_some());
    assert!(node_channels.sender(INTERNAL_METRIC_ID).is_some());
    assert!(node_channels.sender(INTERNAL_DLQ_ID).is_some());
}

// ========== build_source tests ==========

#[cfg(feature = "http-server")]
#[tokio::test]
async fn test_build_http_server_source() {
    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: server
      type: http_server
      to: [sink1]
      config:
        bind: "127.0.0.1:0"
        path: "/"
  sinks:
    - id: sink1
      type: blackhole
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build().await;

    if let Err(err) = result {
        panic!("build http_server source failed: {}", err);
    }
    assert!(engine.sources.contains_key("server"));
}

#[cfg(not(feature = "http-server"))]
#[tokio::test]
async fn test_build_http_server_source_requires_feature() {
    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: server
      type: http_server
      to: [sink1]
  sinks:
    - id: sink1
      type: blackhole
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build().await;

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("http-server"));
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn test_build_http_server_sink() {
    let bind_probe = std::net::TcpListener::bind("127.0.0.1:0");
    if let Err(err) = bind_probe {
        if err.kind() == std::io::ErrorKind::PermissionDenied {
            eprintln!("skipping http_server sink test: bind not permitted");
            return;
        }
        panic!("bind probe failed: {}", err);
    }
    drop(bind_probe);

    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [http_out]
      config:
        urls:
          - name: "default"
            url: "http://example.com"
  sinks:
    - id: http_out
      type: http_server
      config:
        bind: "127.0.0.1:0"
        path: "/latest"
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build().await;

    if let Err(err) = result {
        panic!("build http_server sink failed: {}", err);
    }
    assert!(engine.sinks.contains_key("http_out"));
}

#[cfg(not(feature = "http-server"))]
#[tokio::test]
async fn test_build_http_server_sink_requires_feature() {
    let config = Config::from_yaml(
        r#"
pipeline:
  sources:
    - id: src1
      type: http_client
      to: [http_out]
      config:
        urls:
          - name: "default"
            url: "http://example.com"
  sinks:
    - id: http_out
      type: http_server
      config:
        bind: "127.0.0.1:0"
        path: "/latest"
"#,
    )
    .unwrap();

    let mut engine = Engine::from_config(config).unwrap();
    let result = engine.build().await;

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("http-server"));
}

// ========== Lifecycle verification tests ==========

struct MockSource {
    id: String,
    finish_after: Option<tokio::time::Duration>,
    fail_after: Option<tokio::time::Duration>,
}

#[async_trait::async_trait]
impl crate::source::Source for MockSource {
    fn id(&self) -> &str {
        &self.id
    }

    async fn run(
        &self,
        _sender: crate::source::MessageSender,
        mut shutdown: broadcast::Receiver<()>,
    ) -> crate::error::Result<()> {
        if let Some(d) = self.finish_after {
            tokio::select! {
                _ = tokio::time::sleep(d) => Ok(()),
                _ = shutdown.recv() => Ok(()),
            }
        } else if let Some(d) = self.fail_after {
            tokio::select! {
                _ = tokio::time::sleep(d) => Err(crate::error::Error::source("Mock failure")),
                _ = shutdown.recv() => Ok(()),
            }
        } else {
            let _ = shutdown.recv().await;
            Ok(())
        }
    }
}

#[tokio::test]
async fn test_lifecycle_fail_fast() {
    let mut engine = Engine::from_config(minimal_config()).unwrap();
    let source = Arc::new(MockSource {
        id: "failing".to_string(),
        finish_after: None,
        fail_after: Some(tokio::time::Duration::from_millis(50)),
    });
    add_mock_source_config(&mut engine, "failing");
    engine.sources.insert("failing".to_string(), source);

    let result = tokio::time::timeout(tokio::time::Duration::from_secs(1), engine.run()).await;

    assert!(
        result.is_ok(),
        "Engine should exit within timeout (Fail-Fast triggered)"
    );
    assert!(result.unwrap().is_ok(), "Engine run should return Ok");
}

#[tokio::test]
async fn test_lifecycle_auto_shutdown() {
    let mut engine = Engine::from_config(minimal_config()).unwrap();
    let source = Arc::new(MockSource {
        id: "finishing".to_string(),
        finish_after: Some(tokio::time::Duration::from_millis(50)),
        fail_after: None,
    });
    add_mock_source_config(&mut engine, "finishing");
    engine.sources.insert("finishing".to_string(), source);

    let result = tokio::time::timeout(tokio::time::Duration::from_secs(1), engine.run()).await;
    assert!(
        result.is_ok(),
        "Engine should Auto-Shutdown when source finishes"
    );
}
