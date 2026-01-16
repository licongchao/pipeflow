# Pipeflow 文档导航

[English](INDEX.md)

## 快速导航

| 我想要...                | 从这里开始                                             |
| ------------------------ | ------------------------------------------------------ |
| **快速上手**             | [README_CN.md](../README_CN.md)                        |
| **Configure a pipeline** | [configuration/INDEX_CN.md](configuration/INDEX_CN.md) |
| **理解架构**             | [DESIGN_CN.md](DESIGN_CN.md)                           |
| **参与开发**             | [CLAUDE.md](../CLAUDE.md)                              |

## 文档结构

```text
README_CN.md ──────────► 快速开始、功能概览、CLI 使用
     │
     ▼
configuration/INDEX_CN.md ──► Node-by-node configuration reference
     │                      Sources, Transforms, Sinks, System config
     ▼
DESIGN_CN.md ──────────► 架构设计、设计决策、内部实现
     │                   DAG 模型、消息流、错误处理
     ▼
PROJECT_IMPL_CN.md ────► 实现细节概述
     │
     ▼
CLAUDE.md ─────────────► 开发指南、代码规范
                         面向贡献者和 AI 助手
```

## 按角色分类

### 用户（管道配置者）

1. **[README_CN.md](../README_CN.md)** - 安装、快速开始、CLI 命令
2. **[configuration/INDEX_CN.md](configuration/INDEX_CN.md)** - Complete configuration reference
3. **[configs/examples/](../configs/examples/)** - 可运行的管道示例

### 开发者（贡献者）

1. **[CLAUDE.md](../CLAUDE.md)** - 代码风格、模式、构建命令
2. **[DESIGN_CN.md](DESIGN_CN.md)** - 架构和设计原理
3. **[PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md)** - 模块概览

## 功能文档

| 功能              | 配置参考                                                                      | 示例                                                               |
| ----------------- | ----------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| HTTP Polling      | [configuration/SOURCES_CN.md#http-client-source](configuration/SOURCES_CN.md) | [source_http_poll.yaml](../configs/examples/source_http_poll.yaml)         |
| HTTP Server       | [configuration/SOURCES_CN.md#http-server-source](configuration/SOURCES_CN.md) | [source_http_server.yaml](../configs/examples/source_http_server.yaml)     |
| File Source       | [configuration/SOURCES_CN.md#file-source](configuration/SOURCES_CN.md)        | [source_file.yaml](../configs/examples/source_file.yaml)                   |
| Filtering         | [configuration/TRANSFORMS_CN.md](configuration/TRANSFORMS_CN.md)              | [sink_file.yaml](../configs/examples/sink_file.yaml)                       |
| Field Remapping   | [configuration/TRANSFORMS_CN.md](configuration/TRANSFORMS_CN.md)              | [sink_file.yaml](../configs/examples/sink_file.yaml)                       |
| Windowing         | [configuration/TRANSFORMS_CN.md](configuration/TRANSFORMS_CN.md)              | [transform_window.yaml](../configs/examples/transform_window.yaml)         |
| Dead Letter Queue | [DESIGN.md#dlq](DESIGN.md)                                                    | [feature_dlq_consumer.yaml](../configs/examples/feature_dlq_consumer.yaml) |
| Notifications     | [configuration/SINKS_CN.md#notify-sink](configuration/SINKS_CN.md)            | [sink_notify.yaml](../configs/examples/sink_notify.yaml)                   |

## 语言版本

所有文档均提供中英文版本：

| English                                          | 中文                                                   |
| ------------------------------------------------ | ------------------------------------------------------ |
| [README.md](../README.md)                        | [README_CN.md](../README_CN.md)                        |
| [configuration/INDEX.md](configuration/INDEX.md) | [configuration/INDEX_CN.md](configuration/INDEX_CN.md) |
| [DESIGN.md](DESIGN.md)                           | [DESIGN_CN.md](DESIGN_CN.md)                           |
| [PROJECT_IMPL.md](PROJECT_IMPL.md)               | [PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md)               |
