use std::sync::Arc;

use serde::de::DeserializeOwned;

use crate::error::{Error, Result};
use crate::sink::Sink;
use crate::source::Source;
use crate::transform::Transform;

/// Parse a YAML config value into a typed config struct.
fn parse_node_config<T: DeserializeOwned>(
    config: &serde_yaml::Value,
    node_type: &str,
) -> Result<T> {
    serde_yaml::from_value(config.clone())
        .map_err(|e| Error::config(format!("Invalid {} config: {}", node_type, e)))
}

macro_rules! feature_gated_build {
    ($feature:literal, $config:expr, $node_type:literal, $block:block) => {{
        #[cfg(feature = $feature)]
        {
            $block
        }
        #[cfg(not(feature = $feature))]
        {
            let _ = $config;
            Err(Error::config(concat!(
                $node_type,
                " requires feature '",
                $feature,
                "'"
            )))
        }
    }};
}

pub(crate) fn build_source(
    id: &str,
    source_type: &str,
    config: &serde_yaml::Value,
    system: &crate::config::SystemConfig,
) -> Result<Arc<dyn Source>> {
    let _ = system;
    match source_type {
        "http_client" => {
            feature_gated_build!("http-client", config, "Source type 'http_client'", {
                use crate::source::http_client::{HttpClientConfig, HttpClientSource};
                let mut cfg: HttpClientConfig = parse_node_config(config, "http_client")?;
                cfg.apply_system_retry(system.retry.as_ref());
                Ok(Arc::new(HttpClientSource::new(id, cfg)?))
            })
        }
        "http_server" => {
            feature_gated_build!("http-server", config, "Source type 'http_server'", {
                use crate::source::http_server::{HttpServerConfig, HttpServerSource};
                let cfg: HttpServerConfig = parse_node_config(config, "http_server")?;
                Ok(Arc::new(HttpServerSource::new(id, cfg)?))
            })
        }
        "sql" | "database" => feature_gated_build!("database", config, "Source type 'sql'", {
            use crate::source::sql::{SqlSource, SqlSourceConfig};
            let cfg: SqlSourceConfig = parse_node_config(config, "sql")?;
            Ok(Arc::new(SqlSource::new(id, cfg)?))
        }),
        "redis" => feature_gated_build!("redis", config, "Source type 'redis'", {
            use crate::source::redis::{RedisSource, RedisSourceConfig};
            let cfg: RedisSourceConfig = parse_node_config(config, "redis")?;
            Ok(Arc::new(RedisSource::new(id, cfg)?))
        }),
        "file" => feature_gated_build!("file", config, "Source type 'file'", {
            use crate::source::file::{FileSource, FileSourceConfig};
            let cfg: FileSourceConfig = parse_node_config(config, "file")?;
            Ok(Arc::new(FileSource::new(id, cfg)?))
        }),
        other => Err(Error::config(format!("Unknown source type: {}", other))),
    }
}

pub(crate) fn build_transform(
    config: &crate::config::TransformConfig,
) -> Result<Arc<dyn Transform>> {
    use crate::transform::pipeline::TransformPipeline;

    let mut steps: Vec<Box<dyn crate::transform::step::MultiStep>> =
        Vec::with_capacity(config.steps.len());
    for step_config in &config.steps {
        let step = build_step(step_config)?;
        steps.push(step);
    }

    Ok(Arc::new(TransformPipeline::new(&config.id, steps)))
}

fn build_step(
    config: &crate::config::StepConfig,
) -> Result<Box<dyn crate::transform::step::MultiStep>> {
    match config.step_type.as_str() {
        "filter" => {
            use crate::transform::filter::{FilterStep, FilterStepConfig};
            let cfg: FilterStepConfig = parse_node_config(&config.config, "filter")?;
            Ok(Box::new(FilterStep::new(cfg)?))
        }
        "remap" => {
            use crate::transform::remap::{RemapStep, RemapStepConfig};
            let cfg: RemapStepConfig = parse_node_config(&config.config, "remap")?;
            Ok(Box::new(RemapStep::new(cfg)?))
        }
        "compute" => {
            use crate::transform::compute::{ComputeStep, ComputeStepConfig};
            let cfg: ComputeStepConfig = parse_node_config(&config.config, "compute")?;
            Ok(Box::new(ComputeStep::new(cfg)?))
        }
        "split" => {
            use crate::transform::split::{SplitStep, SplitStepConfig};
            let cfg: SplitStepConfig = parse_node_config(&config.config, "split")?;
            Ok(Box::new(SplitStep::new(cfg)?))
        }
        "switch" => {
            use crate::transform::switch::{SwitchStep, SwitchStepConfig};
            let cfg: SwitchStepConfig = parse_node_config(&config.config, "switch")?;
            Ok(Box::new(SwitchStep::new(cfg)?))
        }
        other => Err(Error::config(format!("Unknown step type: {}", other))),
    }
}

#[cfg(feature = "database")]
use crate::common::PgPoolRegistry;

pub(crate) async fn build_sink(
    config: &crate::config::SinkConfig,
    system: &crate::config::SystemConfig,
    #[cfg(feature = "database")] pg_registry: &mut PgPoolRegistry,
) -> Result<Arc<dyn Sink>> {
    use crate::sink::blackhole::BlackholeSink;

    match config.sink_type.as_str() {
        "console" => {
            use crate::sink::console::{ConsoleSink, ConsoleSinkConfig};
            let cfg: ConsoleSinkConfig = parse_node_config(&config.config, "console")?;
            Ok(Arc::new(ConsoleSink::new(&config.id, cfg)) as Arc<dyn Sink>)
        }
        "file" => feature_gated_build!("file", config, "Sink type 'file'", {
            use crate::sink::file::{FileSink, FileSinkConfig};
            let cfg: FileSinkConfig = parse_node_config(&config.config, "file")?;
            Ok(Arc::new(FileSink::new(&config.id, cfg).await?) as Arc<dyn Sink>)
        }),
        "blackhole" => Ok(Arc::new(BlackholeSink::new(&config.id)) as Arc<dyn Sink>),
        "sql" => feature_gated_build!("database", config, "Sink type 'sql'", {
            use crate::sink::sql::{SqlSink, SqlSinkConfig};
            let cfg: SqlSinkConfig = parse_node_config(&config.config, "sql")?;
            Ok(Arc::new(SqlSink::new(&config.id, cfg, pg_registry).await?) as Arc<dyn Sink>)
        }),
        "http_client" | "http" => {
            feature_gated_build!("http-client", config, "Sink type 'http_client'", {
                use crate::sink::http_client::{HttpClientSink, HttpClientSinkConfig};
                let cfg: HttpClientSinkConfig = parse_node_config(&config.config, "http_client")?;
                Ok(Arc::new(HttpClientSink::new(&config.id, cfg)?) as Arc<dyn Sink>)
            })
        }
        "http_server" => feature_gated_build!("http-server", config, "Sink type 'http_server'", {
            use crate::sink::http_server::{HttpServerSink, HttpServerSinkConfig};
            let cfg: HttpServerSinkConfig = parse_node_config(&config.config, "http_server")?;
            Ok(Arc::new(HttpServerSink::new(&config.id, cfg).await?) as Arc<dyn Sink>)
        }),
        "redis" => feature_gated_build!("redis", config, "Sink type 'redis'", {
            use crate::sink::redis::{RedisSink, RedisSinkConfig};
            let cfg: RedisSinkConfig = parse_node_config(&config.config, "redis")?;
            Ok(Arc::new(RedisSink::new(&config.id, cfg).await?) as Arc<dyn Sink>)
        }),
        "notify::email" => feature_gated_build!("notify", config, "Sink type 'notify::email'", {
            use crate::sink::notify::{EmailNotifyConfig, NotifySink, NotifySinkConfig};
            let cfg: EmailNotifyConfig = parse_node_config(&config.config, "notify::email")?;
            Ok(Arc::new(NotifySink::new(
                &config.id,
                NotifySinkConfig::Email(cfg),
                &system.notify,
                system.data_dir(),
            )?) as Arc<dyn Sink>)
        }),
        "notify::telegram" => {
            feature_gated_build!("notify", config, "Sink type 'notify::telegram'", {
                use crate::sink::notify::{NotifySink, NotifySinkConfig, TelegramNotifyConfig};
                let cfg: TelegramNotifyConfig =
                    parse_node_config(&config.config, "notify::telegram")?;
                Ok(Arc::new(NotifySink::new(
                    &config.id,
                    NotifySinkConfig::Telegram(cfg),
                    &system.notify,
                    system.data_dir(),
                )?) as Arc<dyn Sink>)
            })
        }
        "notify::webhook" => {
            feature_gated_build!("notify", config, "Sink type 'notify::webhook'", {
                use crate::sink::notify::{NotifySink, NotifySinkConfig, WebhookNotifyConfig};
                let cfg: WebhookNotifyConfig =
                    parse_node_config(&config.config, "notify::webhook")?;
                Ok(Arc::new(NotifySink::new(
                    &config.id,
                    NotifySinkConfig::Webhook(cfg),
                    &system.notify,
                    system.data_dir(),
                )?) as Arc<dyn Sink>)
            })
        }
        other => Err(Error::config(format!("Unknown sink type: {}", other))),
    }
}
