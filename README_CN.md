# pipeflow

[![Crates.io](https://img.shields.io/crates/v/pipeflow.svg)](https://crates.io/crates/pipeflow)
[![Documentation](https://docs.rs/pipeflow/badge.svg)](https://docs.rs/pipeflow)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

[English](README.md)

Rust 编写的轻量级、配置驱动的数据管道框架。

```text
Source → Transform → Sink
```

## 特性 (Features)

- **YAML 配置**: 声明式的管道定义，支持 DAG 校验（ID 重复、`to` 目标缺失、环路检测）。
- **扇出 (Fan-out)**: 一个 Source 可以将数据分发给多个 Sink。
- **内置节点**:
  - Sources: `http_client`, `http_server`, `file`, `redis`, `sql`
  - Sinks: `console`, `file`, `blackhole`, `http_client`, `http_server`, `redis`, `sql`, `notify::email`, `notify::telegram`, `notify::webhook`
- **管理 API**: 可选的 HTTP API (`/health`, `/metrics`, `/config`, `/config/graph`)，仅供内部使用
- **CLI 工具**: `run` (运行), `config validate` (校验), `config show` (查看), `config graph` (图示)

## 特性标志 (Feature Flags)

Pipeflow 使用 Cargo features 来管理可选依赖。

- `api`: 启用管理 API 服务器。
- `http-client` (默认): 启用 `http_client` Source 和 Sink。
- `http-server`: 启用 `http_server` Source 和 Sink。
- `database`: 启用 `sql` Source 和 Sink。
- `redis`: 启用 `redis` Source 和 Sink。
- `file` (默认): 启用 `file` Source 和 Sink。
- `notify` (默认): 启用 `notify::email`、`notify::telegram`、`notify::webhook` Sink。

仅构建核心功能（不包含可选 Source/Sink）：

```bash
cargo build --no-default-features
```

如果管道配置引用了被禁用特性背后的节点，`Engine::build()` 将返回配置错误，说明需要哪个特性。

## 快速开始 (Quick Start)

### 环境要求

- Rust 1.92 或更高版本 (使用 Rust 2024 edition)

### 安装

确保在 `Cargo.toml` 中为 tokio 开启 full features：

```toml
[dependencies]
tokio = { version = "1.50.0", features = ["full"] }
```

```bash
cargo add pipeflow
```

### 配置

创建一个管道配置文件 `pipeline.yaml`:

```yaml
system:
  # Management API configuration (optional, internal use only)
  # Binds to localhost by default. Use a reverse proxy for external access.
  api:
    enabled: true
    port: 8000
    # bind: "127.0.0.1"  # Default: localhost only
  # channel_size: default buffer size for transform/sink/internal channels (default: 256)
  channel_size: 1024

pipeline:
  sources:
    - id: api_poller
      type: http_client
      config:
        url: "https://httpbin.org/json"
        interval: "10s"
        # schedule: "0 0 * * *" # Run daily at 00:00 (local time, 5 fields; seconds default to 0)

  transforms:
    - id: pass_through
      inputs: [api_poller]
      outputs: [console]

  sinks:
    - id: console
      type: console
      config:
        format: pretty
```

#### 节点连线

Pipeflow 的连线方式为 `source -> transform -> sink`:

- Source 与 Transform 都通过 `to` 声明下游目标（Transform/Sink/Internal）。
- Source 和 Transform 的 `to` 不能为空。
- Transform 可以省略 `steps` 以充当直通节点。
- Sink 是终点节点，不声明 `to`；其目标由 sink 类型/配置定义（如文件路径）。

#### 从目录加载

所有接受 `CONFIG` 的命令也接受 **目录**。当提供目录时，pipeflow 会按 **字典序** 加载所有 `*.yaml` / `*.yml` 文件，并将它们合并为单个配置，然后再进行标准化和校验。

这对于大型管道非常有用：

```bash
# 基于目录的配置
pipeflow run ./configs/
pipeflow config validate ./configs/
pipeflow config show ./configs/ --format yaml
```

### 运行 (编程方式)

```rust
use pipeflow::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::from_file("pipeline.yaml")?;
    let mut engine = Engine::from_config(config)?;
    engine.build().await?;
    engine.run().await
}
```

## 节点类型 (Node Types)

### Sources

| 类型          | 描述              | 状态   |
| ------------- | ----------------- | ------ |
| `http_client` | HTTP 轮询         | 已实现 |
| `http_server` | HTTP 推送/Webhook | 已实现 |
| `redis`       | Redis GET 轮询    | 已实现 |
| `sql`         | SQL 轮询          | 已实现 |
| `file`        | 文件监听          | 已实现 |

### Transforms

| 类型      | 描述                     | I/O   | 状态   |
| --------- | ------------------------ | ----- | ------ |
| `filter`  | 条件过滤                 | 1:0/1 | 已实现 |
| `compute` | 数学表达式计算           | 1:1   | 已实现 |
| `remap`   | 字段映射 (步骤)          | 1:1   | 已实现 |
| `split`   | 拆分 1 到 N 条消息       | 1:N   | 已实现 |
| `switch`  | 按条件路由到不同目标     | 1:1   | 已实现 |

### Sinks

| 类型               | 描述              | 状态   |
| ------------------ | ----------------- | ------ |
| `blackhole`        | 丢弃消息          | 已实现 |
| `console`          | 打印到标准输出    | 已实现 |
| `file`             | 写入文件          | 已实现 |
| `sql`              | SQL 数据库插入    | 已实现 |
| `redis`            | Redis 操作        | 已实现 |
| `http_client`      | HTTP API 调用     | 已实现 |
| `http_server`      | HTTP 拉取端点     | 已实现 |
| `notify::email`    | 邮件通知          | 已实现 |
| `notify::telegram` | Telegram 通知     | 已实现 |
| `notify::webhook`  | Webhook 通知      | 已实现 |

### Internal Channels

内部通道是内置的消息通道，可像普通目标一样路由：

- IDs: `internal::audit`, `internal::event`, `internal::notify`, `internal::metric`, `internal::dlq`
- 在 `pipeline.internal` 下配置 `to`、可选 `channel_size`、可选 `log`
- `to` 可以为空（仅日志/直接丢弃）
- 默认日志级别：`audit`/`metric` = `debug`, `notify` = `info`, `event`/`dlq` = `warn`
- 如果消息投递到内部通道，其 payload 必须匹配对应结构，否则会被丢弃并记录警告。

### 配置参考

有关所有支持的 Source 和 Sink 的详细配置参数，请参阅 [docs/configuration/INDEX_CN.md](docs/configuration/INDEX_CN.md)。

## 通道缓冲区配置

Pipeflow 使用每个节点独立的 `tokio::sync::mpsc` 通道连接 Transform/Sink/Internal。
默认缓冲大小通过 `system.channel_size` 设置，并可在节点上使用 `channel_size` 覆盖。

```yaml
system:
  channel_size: 1024

pipeline:
  transforms:
    - id: enrich
      to: [sink1]
      channel_size: 2048
  sinks:
    - id: sink1
      type: file
      channel_size: 512
  internal:
    event:
      channel_size: 128
```

## 死信队列 (Dead Letter Queue)

失败消息会路由到内部通道 `internal::dlq`，可以通过 `pipeline.internal.dlq.to` 连接到任意 Sink/Transform。链深度保护 (Chain-depth protection) 可防止无限循环（最大深度: 8）。

**当前状态:**

- `internal::dlq` 路由: 已实现
- 链深度保护: 已实现
- Transform/Sink 错误时的自动 DLQ 路由: 已实现

完整设计请参阅 `docs/DESIGN_CN.md`。

## CLI 命令

```bash
# 运行管道
pipeflow run config.yaml

# 运行并显示详细/调试输出
pipeflow -v run config.yaml

# 校验配置
pipeflow config validate config.yaml

# 显示管道图 (ASCII)
pipeflow config graph config.yaml

# 显示合并 + 标准化后的配置
pipeflow config show config.yaml --format yaml
```

**全局参数:**

- `-v, --verbose` - 启用 debug 日志

注意:

- `pipeflow config validate` 检查 YAML 结构和管道连线（ID、引用、环路、内部通道路由）。它 **不会** 校验节点特定的
  `config` 内容（例如必须的 `http_client.urls`）；这些在 `Engine::build()`（因此也在 `pipeflow run`）期间通过
  serde 校验。
- 如果你使用基于目录的配置，`config show` 会显示合并 + 标准化后的结果。

## 分布式与高可用

**Pipeflow 设计为独立运行 (Stand-alone)。**

为了保持架构简单且健壮 (KISS 原则)，Pipeflow 不实现复杂的分布式协调协议（如 Raft 或 Paxos）。

- **持久化**: 状态（如静默记录）存储在本地文件系统（默认为 `./data`）。我们移除了像 Redis 这样的复杂分布式后端用于静默，以支持简单性和文件系统原子性。
- **扩展**: 我们推荐 **手动分片 (Manual Sharding)**。部署多个独立实例，每个实例处理不同的配置文件子集。
- **高可用**: 使用详细的健康检查（例如 K8s 存活探针）来重启失败的实例。如果你需要跨实例共享状态（例如共享静默），请将共享卷 (NFS/EFS) 挂载到 `data_dir`。

## 文档

- **[docs/INDEX_CN.md](docs/INDEX_CN.md)** - 文档导航
- **[docs/configuration/INDEX_CN.md](docs/configuration/INDEX_CN.md)** - 完整配置参考
- **[docs/DESIGN_CN.md](docs/DESIGN_CN.md)** - 架构与设计决策
- **[configs/examples/](configs/examples/)** - 可运行的示例配置

## 测试

```bash
# 单元 + 集成测试
cargo test --all-features

# Lint (clippy)
cargo clippy --all-targets --all-features -- -D warnings

# 格式检查
cargo fmt --all -- --check
```

## 许可证

MIT
