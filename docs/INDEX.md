# Pipeflow Documentation

[中文](INDEX_CN.md)

## Quick Navigation

| I want to... | Start here |
|--------------|------------|
| **Get started quickly** | [README.md](../README.md) |
| **Configure a pipeline** | [CONFIGURATION.md](CONFIGURATION.md) |
| **Understand the architecture** | [DESIGN.md](DESIGN.md) |
| **Contribute to pipeflow** | [CLAUDE.md](../CLAUDE.md) |

## Documentation Map

```text
README.md ─────────────► Quick start, feature overview, CLI usage
     │
     ▼
CONFIGURATION.md ──────► Node-by-node configuration reference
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
2. **[CONFIGURATION.md](CONFIGURATION.md)** - Complete configuration reference
3. **[examples/](../examples/)** - Working pipeline examples

### Developers (Contributors)

1. **[CLAUDE.md](../CLAUDE.md)** - Code style, patterns, build commands
2. **[DESIGN.md](DESIGN.md)** - Architecture and design rationale
3. **[PROJECT_IMPL.md](PROJECT_IMPL.md)** - Module overview

## Feature Documentation

| Feature | Config Reference | Example |
|---------|------------------|---------|
| HTTP Polling | [CONFIGURATION.md#http_client](CONFIGURATION.md) | [http_to_console.yaml](../examples/http_to_console.yaml) |
| HTTP Server | [CONFIGURATION.md#http_server](CONFIGURATION.md) | [http_server_to_console.yaml](../examples/http_server_to_console.yaml) |
| File Source | [CONFIGURATION.md#file-source](CONFIGURATION.md) | [file_to_console.yaml](../examples/file_to_console.yaml) |
| Filtering | [CONFIGURATION.md#filter](CONFIGURATION.md) | [filter_and_remap.yaml](../examples/filter_and_remap.yaml) |
| Field Remapping | [CONFIGURATION.md#remap](CONFIGURATION.md) | [filter_and_remap.yaml](../examples/filter_and_remap.yaml) |
| Windowing | [CONFIGURATION.md#window](CONFIGURATION.md) | [window_example.yaml](../examples/window_example.yaml) |
| Dead Letter Queue | [DESIGN.md#dlq](DESIGN.md) | [dlq_example.yaml](../examples/dlq_example.yaml) |
| Notifications | [CONFIGURATION.md#notify](CONFIGURATION.md) | [notify_example.yaml](../examples/notify_example.yaml) |

## Translations

All documentation is available in English and Chinese:

| English | 中文 |
|---------|------|
| [README.md](../README.md) | [README_CN.md](../README_CN.md) |
| [CONFIGURATION.md](CONFIGURATION.md) | [CONFIGURATION_CN.md](CONFIGURATION_CN.md) |
| [DESIGN.md](DESIGN.md) | [DESIGN_CN.md](DESIGN_CN.md) |
| [PROJECT_IMPL.md](PROJECT_IMPL.md) | [PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md) |
