# 管道示例 (Pipeline Examples)

[English](README.md)

本目录包含演示 pipeflow 特性的示例管道配置。

## 示例（按复杂度）

### 初级 (Beginner)

| 文件                         | 描述                                   |
| ---------------------------- | -------------------------------------- |
| `source_http_poll.yaml`      | 基础 HTTP 轮询并输出到控制台。         |
| `source_http_server.yaml`    | HTTP webhook 输入并输出到控制台。      |
| `source_file.yaml`           | 从文件读取行并打印到控制台。           |
| `source_sql.yaml`            | 轮询 SQLite 数据库并输出每行。         |
| `feature_dlq_consumer.yaml`  | 消费系统 DLQ 并写入文件。              |
| `source_redis.yaml`          | Redis GET 轮询并进行 SET + TTL 输出。  |
| `sink_notify.yaml`           | 将系统通知路由到 notify sinks。        |
| `feature_system_config.yaml` | 系统配置示例 (DLQ, Event 日志, 轮转)。 |

### 中级 (Intermediate)

| 文件                    | 描述                                               |
| ----------------------- | -------------------------------------------------- |
| `sink_file.yaml`        | HTTP 轮询 + filter/remap 变换，文件输出。          |
| `pipeline_complex.yaml` | 多 Source 扇出到多个 Sink，演示 DAG 拓扑。         |
| `sink_sql.yaml`         | HTTP 轮询到 SQLite，演示哈希 ID + SQL UPSERT。     |
| `transform_window.yaml` | 窗口聚合 (时间/计数触发) 示例。                    |
| `transform_split.yaml`  | Split 变换示例 (1-to-N 消息拆分)。                 |

### 高级 / 真实案例 (Advanced / Real-World)

| 文件                      | 描述                                                                     |
| ------------------------- | ------------------------------------------------------------------------ |
| `configs/crypto_redis_pg/` | 真实世界的加密货币指标管道，输出到 Redis 和 Postgres，带标签指标。        |

## 如何运行

```bash
# 运行单个配置文件
cargo run -- run configs/examples/source_http_poll.yaml

# 运行并显示详细/调试输出
cargo run -- -v run configs/examples/source_http_poll.yaml

# 校验配置但不运行
cargo run -- config validate configs/examples/source_http_poll.yaml

# 显示合并 + 标准化后的配置
cargo run -- config show configs/examples/source_http_poll.yaml --format yaml

# 从目录运行 (合并所有 YAML 文件)
cargo run -- run configs/crypto_redis_pg/
```

## 配置参考

详见 [docs/configuration/INDEX_CN.md](../../docs/configuration/INDEX_CN.md)。
