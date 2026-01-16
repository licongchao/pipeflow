# Pipeflow Documentation

[中文](INDEX_CN.md)

## Quick Navigation

| I want to...                    | Start here                                       |
| ------------------------------- | ------------------------------------------------ |
| **Get started quickly**         | [README.md](../README.md)                        |
| **Configure a pipeline**        | [configuration/INDEX.md](configuration/INDEX.md) |
| **Understand the architecture** | [DESIGN.md](DESIGN.md)                           |
| **Contribute to pipeflow**      | [CLAUDE.md](../CLAUDE.md)                        |

## Documentation Map

```text
README.md ─────────────► Quick start, feature overview, CLI usage
     │
     ▼
configuration/INDEX.md ──► Node-by-node configuration reference
     │                   Sources, Transforms, Sinks, System config
     ▼
DESIGN.md ─────────────► Architecture, design decisions, internals
     │                   DAG model, message flow, error handling
     ▼
PROJECT_IMPL.md ───────► Implementation details (summary)
     │
     ▼
CLAUDE.md ─────────────► Development guidelines, code patterns
                         For contributors and AI assistants
```

## By Audience

### Users (Pipeline Authors)

1. **[README.md](../README.md)** - Installation, quick start, CLI commands
2. **[configuration/INDEX.md](configuration/INDEX.md)** - Complete configuration reference
3. **[configs/examples/](../configs/examples/)** - Working pipeline examples

### Developers (Contributors)

1. **[CLAUDE.md](../CLAUDE.md)** - Code style, patterns, build commands
2. **[DESIGN.md](DESIGN.md)** - Architecture and design rationale
3. **[PROJECT_IMPL.md](PROJECT_IMPL.md)** - Module overview

## Feature Documentation

| Feature           | Config Reference                                                        | Example                                                            |
| ----------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------ |
| HTTP Polling      | [configuration/SOURCES.md#http-client-source](configuration/SOURCES.md) | [source_http_poll.yaml](../configs/examples/source_http_poll.yaml)         |
| HTTP Server       | [configuration/SOURCES.md#http-server-source](configuration/SOURCES.md) | [source_http_server.yaml](../configs/examples/source_http_server.yaml)     |
| File Source       | [configuration/SOURCES.md#file-source](configuration/SOURCES.md)        | [source_file.yaml](../configs/examples/source_file.yaml)                   |
| Filtering         | [configuration/TRANSFORMS.md](configuration/TRANSFORMS.md)              | [sink_file.yaml](../configs/examples/sink_file.yaml)                       |
| Field Remapping   | [configuration/TRANSFORMS.md](configuration/TRANSFORMS.md)              | [sink_file.yaml](../configs/examples/sink_file.yaml)                       |
| Windowing         | [configuration/TRANSFORMS.md](configuration/TRANSFORMS.md)              | [transform_window.yaml](../configs/examples/transform_window.yaml)         |
| Dead Letter Queue | [DESIGN.md#dlq](DESIGN.md)                                              | [feature_dlq_consumer.yaml](../configs/examples/feature_dlq_consumer.yaml) |
| Notifications     | [configuration/SINKS.md#notify-sink](configuration/SINKS.md)            | [sink_notify.yaml](../configs/examples/sink_notify.yaml)                   |

## Translations

All documentation is available in English and Chinese:

| English                                          | 中文                                                   |
| ------------------------------------------------ | ------------------------------------------------------ |
| [README.md](../README.md)                        | [README_CN.md](../README_CN.md)                        |
| [configuration/INDEX.md](configuration/INDEX.md) | [configuration/INDEX_CN.md](configuration/INDEX_CN.md) |
| [DESIGN.md](DESIGN.md)                           | [DESIGN_CN.md](DESIGN_CN.md)                           |
| [PROJECT_IMPL.md](PROJECT_IMPL.md)               | [PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md)               |
