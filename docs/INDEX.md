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
3. **[examples/](../examples/)** - Working pipeline examples

### Developers (Contributors)

1. **[CLAUDE.md](../CLAUDE.md)** - Code style, patterns, build commands
2. **[DESIGN.md](DESIGN.md)** - Architecture and design rationale
3. **[PROJECT_IMPL.md](PROJECT_IMPL.md)** - Module overview

## Feature Documentation

| Feature           | Config Reference                                                        | Example                                                                |
| ----------------- | ----------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| HTTP Polling      | [configuration/SOURCES.md#http-client-source](configuration/SOURCES.md) | [http_to_console.yaml](../examples/http_to_console.yaml)               |
| HTTP Server       | [configuration/SOURCES.md#http-server-source](configuration/SOURCES.md) | [http_server_to_console.yaml](../examples/http_server_to_console.yaml) |
| File Source       | [configuration/SOURCES.md#file-source](configuration/SOURCES.md)        | [file_to_console.yaml](../examples/file_to_console.yaml)               |
| Filtering         | [configuration/TRANSFORMS.md](configuration/TRANSFORMS.md)              | [filter_and_remap.yaml](../examples/filter_and_remap.yaml)             |
| Field Remapping   | [configuration/TRANSFORMS.md](configuration/TRANSFORMS.md)              | [filter_and_remap.yaml](../examples/filter_and_remap.yaml)             |
| Windowing         | [configuration/TRANSFORMS.md](configuration/TRANSFORMS.md)              | [window_example.yaml](../examples/window_example.yaml)                 |
| Dead Letter Queue | [DESIGN.md#dlq](DESIGN.md)                                              | [dlq_example.yaml](../examples/dlq_example.yaml)                       |
| Notifications     | [configuration/SINKS.md#notify-sink](configuration/SINKS.md)            | [notify_example.yaml](../examples/notify_example.yaml)                 |

## Translations

All documentation is available in English and Chinese:

| English                                          | 中文                                                   |
| ------------------------------------------------ | ------------------------------------------------------ |
| [README.md](../README.md)                        | [README_CN.md](../README_CN.md)                        |
| [configuration/INDEX.md](configuration/INDEX.md) | [configuration/INDEX_CN.md](configuration/INDEX_CN.md) |
| [DESIGN.md](DESIGN.md)                           | [DESIGN_CN.md](DESIGN_CN.md)                           |
| [PROJECT_IMPL.md](PROJECT_IMPL.md)               | [PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md)               |
