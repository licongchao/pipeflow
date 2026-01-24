# Configuration Reference

[中文](INDEX_CN.md)

This directory provides detailed configuration parameters for pipeflow nodes.

## Quick Map

| I want to configure...                     | Go to                          |
| ------------------------------------------ | ------------------------------ |
| **Variables** (`${...}`, `$ENV:...`)       | [SYNTAX.md](SYNTAX.md)         |
| **Sources** (Ingress)                      | [SOURCES.md](SOURCES.md)       |
| **Transforms** (Processing steps)          | [TRANSFORMS.md](TRANSFORMS.md) |
| **Sinks** (Output destinations)            | [SINKS.md](SINKS.md)           |
| **Internal channels** (audit/event/metric) | [SYSTEM.md](SYSTEM.md)         |
| **System** (API, logging, defaults)        | [SYSTEM.md](SYSTEM.md)         |

## Configuration Model

A Pipeflow pipeline is defined in a YAML file (or multiple files).

```yaml
pipeline:
  sources:
    - id: my_source
      type: http_client
      to: [my_transform]
      config: ...

  transforms:
    - id: my_transform
      to: [my_sink]
      steps: ...

  sinks:
    - id: my_sink
      type: file
      config: ...

system:
  api:
    enabled: true
```
