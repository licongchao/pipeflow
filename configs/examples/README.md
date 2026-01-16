# Pipeline Examples

[中文文档](README_CN.md)

This directory contains example pipeline configurations demonstrating pipeflow features.

## Examples by Complexity

### Beginner

| File                         | Description                                           |
| ---------------------------- | ----------------------------------------------------- |
| `source_http_poll.yaml`      | Basic HTTP polling with console output.               |
| `source_http_server.yaml`    | HTTP webhook input with console output.               |
| `source_file.yaml`           | Read lines from a file and print them to the console. |
| `source_sql.yaml`            | Poll a SQLite database and print each row.            |
| `feature_dlq_consumer.yaml`  | Consume system DLQ and write to file.                 |
| `source_redis.yaml`          | Redis GET polling with SET + TTL output.              |
| `sink_notify.yaml`           | Route system notifications to notify sinks.           |
| `feature_system_config.yaml` | System configuration (DLQ, Event logs, Rotation).     |

### Intermediate

| File                    | Description                                                                   |
| ----------------------- | ----------------------------------------------------------------------------- |
| `sink_file.yaml`        | HTTP polling with filter + remap transforms, file output.                     |
| `pipeline_complex.yaml` | Multi-source fan-out to multiple sinks demonstrating DAG topology.            |
| `sink_sql.yaml`         | HTTP polling to SQLite with deterministic hash id + SQL UPSERT.               |
| `transform_window.yaml` | Window aggregation (time/count based) example.                                |
| `transform_split.yaml`  | Split transform example (1-to-N message splitting).                           |

### Advanced / Real-World

| File                      | Description                                                                   |
| ------------------------- | ----------------------------------------------------------------------------- |
| `configs/crypto_redis_pg/` | Real-world crypto metrics pipeline to Redis and Postgres with tagged metrics. |

## How to Run

```bash
# Run a single config file
cargo run -- run configs/examples/source_http_poll.yaml

# Run with verbose/debug output
cargo run -- -v run configs/examples/source_http_poll.yaml

# Validate configuration without running
cargo run -- config validate configs/examples/source_http_poll.yaml

# Show merged + normalized configuration
cargo run -- config show configs/examples/source_http_poll.yaml --format yaml

# Run from a directory (merges all YAML files)
cargo run -- run configs/crypto_redis_pg/
```

## Configuration Reference

See [docs/configuration/INDEX.md](../../docs/configuration/INDEX.md) for full parameter definitions.
