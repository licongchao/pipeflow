# Pipeflow 文档导航

[English](INDEX.md)

## 快速导航

| 我想要... | 从这里开始 |
|-----------|------------|
| **快速上手** | [README_CN.md](../README_CN.md) |
| **配置管道** | [CONFIGURATION_CN.md](CONFIGURATION_CN.md) |
| **理解架构** | [DESIGN_CN.md](DESIGN_CN.md) |
| **参与开发** | [CLAUDE.md](../CLAUDE.md) |

## 文档结构

```text
README_CN.md ──────────► 快速开始、功能概览、CLI 使用
     │
     ▼
CONFIGURATION_CN.md ───► 节点配置参考
     │                   Sources、Transforms、Sinks、系统配置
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
2. **[CONFIGURATION_CN.md](CONFIGURATION_CN.md)** - 完整配置参考
3. **[examples/](../examples/)** - 可运行的管道示例

### 开发者（贡献者）

1. **[CLAUDE.md](../CLAUDE.md)** - 代码风格、模式、构建命令
2. **[DESIGN_CN.md](DESIGN_CN.md)** - 架构和设计原理
3. **[PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md)** - 模块概览

## 功能文档

| 功能 | 配置参考 | 示例 |
|------|----------|------|
| HTTP 轮询 | [CONFIGURATION_CN.md#http_client](CONFIGURATION_CN.md) | [http_to_console.yaml](../examples/http_to_console.yaml) |
| HTTP 服务器 | [CONFIGURATION_CN.md#http_server](CONFIGURATION_CN.md) | [http_server_to_console.yaml](../examples/http_server_to_console.yaml) |
| 文件源 | [CONFIGURATION_CN.md#file-source](CONFIGURATION_CN.md) | [file_to_console.yaml](../examples/file_to_console.yaml) |
| 过滤 | [CONFIGURATION_CN.md#filter](CONFIGURATION_CN.md) | [filter_and_remap.yaml](../examples/filter_and_remap.yaml) |
| 字段映射 | [CONFIGURATION_CN.md#remap](CONFIGURATION_CN.md) | [filter_and_remap.yaml](../examples/filter_and_remap.yaml) |
| 窗口聚合 | [CONFIGURATION_CN.md#window](CONFIGURATION_CN.md) | [window_example.yaml](../examples/window_example.yaml) |
| 死信队列 | [DESIGN_CN.md#dlq](DESIGN_CN.md) | [dlq_example.yaml](../examples/dlq_example.yaml) |
| 通知 | [CONFIGURATION_CN.md#notify](CONFIGURATION_CN.md) | [notify_example.yaml](../examples/notify_example.yaml) |

## 语言版本

所有文档均提供中英文版本：

| English | 中文 |
|---------|------|
| [README.md](../README.md) | [README_CN.md](../README_CN.md) |
| [CONFIGURATION.md](CONFIGURATION.md) | [CONFIGURATION_CN.md](CONFIGURATION_CN.md) |
| [DESIGN.md](DESIGN.md) | [DESIGN_CN.md](DESIGN_CN.md) |
| [PROJECT_IMPL.md](PROJECT_IMPL.md) | [PROJECT_IMPL_CN.md](PROJECT_IMPL_CN.md) |
