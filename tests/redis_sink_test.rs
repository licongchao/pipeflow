use redis::AsyncCommands;
use serde_json::json;

use pipeflow::common::message::Message;
use pipeflow::sink::Sink;
use pipeflow::sink::redis::{RedisSink, RedisSinkConfig, RedisTtlConfig, RedisValueConfig};

const REDIS_URL: &str = "redis://127.0.0.1:6379/0";

async fn get_redis_conn() -> redis::aio::MultiplexedConnection {
    let client = redis::Client::open(REDIS_URL).unwrap();
    client.get_multiplexed_async_connection().await.unwrap()
}

#[tokio::test]
async fn test_redis_sink_single_key() {
    let mut conn = get_redis_conn().await;
    let _: () = conn.del("test_single_key").await.unwrap();

    let config = RedisSinkConfig {
        url: REDIS_URL.to_string(),
        key: Some(RedisValueConfig {
            from: None,
            value: Some(json!("test_single_key")),
        }),
        value: Some(RedisValueConfig {
            from: None,
            value: Some(json!("test_value")),
        }),
        items: None,
        ttl: None,
    };

    let sink = RedisSink::new("test_redis", config).await.unwrap();
    let msg = Message::new("test", json!({}));

    let _ = sink.process(std::sync::Arc::new(msg)).await.unwrap();

    let val: String = conn.get("test_single_key").await.unwrap();
    assert_eq!(val, "test_value");
}

#[tokio::test]
async fn test_redis_sink_batch_mset() {
    let mut conn = get_redis_conn().await;
    let _: () = conn.del(&["batch_k1", "batch_k2"]).await.unwrap();

    let config = RedisSinkConfig {
        url: REDIS_URL.to_string(),
        key: None,
        value: None,
        items: Some(RedisValueConfig {
            from: Some("$".to_string()),
            value: None,
        }),
        ttl: None,
    };

    let sink = RedisSink::new("test_redis_batch", config).await.unwrap();
    let payload = json!({
        "batch_k1": "v1",
        "batch_k2": "v2"
    });
    let msg = Message::new("test", payload);

    let _ = sink.process(std::sync::Arc::new(msg)).await.unwrap();

    let val1: String = conn.get("batch_k1").await.unwrap();
    let val2: String = conn.get("batch_k2").await.unwrap();
    assert_eq!(val1, "v1");
    assert_eq!(val2, "v2");
}

#[tokio::test]
async fn test_redis_sink_ttl() {
    let mut conn = get_redis_conn().await;
    let _: () = conn.del("test_ttl_key").await.unwrap();

    let config = RedisSinkConfig {
        url: REDIS_URL.to_string(),
        key: Some(RedisValueConfig {
            from: None,
            value: Some(json!("test_ttl_key")),
        }),
        value: Some(RedisValueConfig {
            from: None,
            value: Some(json!("val")),
        }),
        items: None,
        ttl: Some(RedisTtlConfig::Static("5s".to_string())),
    };

    let sink = RedisSink::new("test_redis_ttl", config).await.unwrap();
    let msg = Message::new("test", json!({}));

    let _ = sink.process(std::sync::Arc::new(msg)).await.unwrap();

    let ttl: i64 = conn.ttl("test_ttl_key").await.unwrap();
    assert!(
        ttl > 0 && ttl <= 5,
        "TTL should be between 0 and 5, got {}",
        ttl
    );
}

#[tokio::test]
async fn test_redis_sink_batch_pipeline_ttl() {
    let mut conn = get_redis_conn().await;
    let _: () = conn.del(&["pipe_k1", "pipe_k2"]).await.unwrap();

    let config = RedisSinkConfig {
        url: REDIS_URL.to_string(),
        key: None,
        value: None,
        items: Some(RedisValueConfig {
            from: Some("$".to_string()),
            value: None,
        }),
        ttl: Some(RedisTtlConfig::Static("10s".to_string())),
    };

    let sink = RedisSink::new("test_redis_pipe", config).await.unwrap();
    let payload = json!({
        "pipe_k1": "v1",
        "pipe_k2": "v2"
    });
    let msg = Message::new("test", payload);

    let _ = sink.process(std::sync::Arc::new(msg)).await.unwrap();

    let ttl1: i64 = conn.ttl("pipe_k1").await.unwrap();
    let ttl2: i64 = conn.ttl("pipe_k2").await.unwrap();

    assert!(ttl1 > 0 && ttl1 <= 10);
    assert!(ttl2 > 0 && ttl2 <= 10);
}
