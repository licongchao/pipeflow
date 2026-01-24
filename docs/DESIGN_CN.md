# pipeflow 设计文档

[English](DESIGN.md)

## 概述

pipeflow 是一个 Rust 编写的轻量级、配置驱动的数据管道框架。
它遵循经典的 ETL 模式，采用 DAG (有向无环图) 执行模型。

```text
Source (源) → Transform (变换) → Sink (汇)
```

本文档描述 pipeflow 的架构和设计决策。
配置详情和快速入门请参阅 [README_CN.md](../README_CN.md)。

## 设计决策

| 决策      | 选择                        | 理由                                        |
| --------- | --------------------------- | ------------------------------------------- |
| 数据格式  | `Message { meta, payload }` | 通用元数据 + JSON 负载                      |
| Remap DSL | 类 JSONPath                 | 简单的字段映射，例如 `$.data.price`         |
| 通道模型  | 每节点 `mpsc` 通道           | 有界队列，显式背压与丢弃                    |
| 错误处理  | 内部通道                     | 失败消息 → DLQ, 错误 → Event, 警报 → Notify |
| 配置      | YAML + DAG 校验             | 声明式，加载时进行环路检测                  |

## 配置加载与标准化 (已实现)

Pipeflow 通过 `Config::from_file(path)` 加载配置：

- **文件**: 解析单个 YAML 文件。
- **目录**: 按 **字典序** 加载所有 `*.yaml` / `*.yml` 文件并合并它们。

加载后，配置会被 **标准化** 然后 **校验**：

- **内部通道**:
  - 内置通道可用：`internal::audit/event/notify/metric/dlq`。
  - 路由与日志配置在 `pipeline.internal` 中（通道可为空）。
  - 默认通道缓冲来自 `system.channel_size`，可用节点级 `channel_size` 覆盖。

校验侧重于 **管道连线语义** (唯一 ID、引用、`to` 目标缺失、未使用节点、环路检测和内部通道路由约束)。节点特定的 `config` 模式（例如 `http_client` 的必填字段）在 `Engine::build()` 期间进行校验。

## 管道连线模型

Pipeflow 支持灵活的 DAG 连线：

- **Sources** 通过非空 `to` 声明下游目标（Transform/Sink/Internal）。
- **Transforms** 通过非空 `to` 声明下游目标（Transform/Sink/Internal）。
- **Transform chaining** (变换链) 受支持：变换可以连接到其他变换以进行多阶段处理。
- **Transforms** 可以省略 `steps` 以充当直通路由。
- **Sinks** 为终点节点，不声明 `to`；它们的目标由 sink 类型/配置定义。
- **Transforms/Sinks/Internal** 各自拥有有界通道（`channel_size` 覆盖，默认 `system.channel_size`）。
- **内部通道** 的 `to` 可为空（仅日志/直接丢弃）。
- **Switch** 可按消息覆盖路由目标；`routes[*].to` 与 `default_to` 必须是变换顶层 `to` 的子集。

变换链示例：

```yaml
transforms:
  - id: stage1
    to: [stage2] # 输出到另一个变换
  - id: stage2
    to: [sink]
```

## 核心数据模型

### Message (消息)

```rust
pub struct Message {
    pub meta: MessageMeta,
    pub payload: serde_json::Value,
}

pub struct MessageMeta {
    pub id: Uuid,                          // UUIDv7 用于时间排序
    pub timestamp: i64,                    // 创建时间戳 (ms)
    pub source_node: String,               // 发起节点 ID
    pub correlation_id: Option<Uuid>,      // 用于追踪事件链
    pub chain_depth: u8,                   // 防止无限循环
    pub tags: HashMap<String, String>,     // 自定义键值对
    pub ttl: Option<serde_json::Value>,    // 来自源配置的可选 TTL
    pub route_targets: Option<Vec<String>>, // Switch 生成的内部路由目标（不序列化）
}
```

### Internal Channels (内部通道) (已实现)

内部通道用于错误路由与可观测性：

| 通道  | ID                 | 数据类型  | 描述                 |
| ----- | ------------------ | --------- | -------------------- |
| DLQ   | `internal::dlq`     | `Message` | 处理失败的原始消息   |
| Event | `internal::event`   | `Event`   | 结构化的错误信息     |
| Audit | `internal::audit`   | `Audit`   | 节点成功/失败记录    |
| Notify| `internal::notify`  | `Notify`  | 通知载荷             |
| Metric| `internal::metric`  | `Metric`  | 运行时指标           |

内部通道会校验 `msg.payload` 是否符合对应结构，不符合则丢弃并记录警告。
若消息目标不是内部通道，则 payload 视为常规业务负载（任意 JSON）。

内部通道日志可通过 `pipeline.internal.*.log` 开关与定级。
默认日志级别：audit/metric=`debug`，notify=`info`，event/dlq=`warn`。

**路由行为**:

- 变换/汇错误 → DLQ (原始消息) + Event (错误详情)
- 缓冲区溢出 → Event (错误详情) + Notify (可选告警)
- 源错误 → 仅 Event (错误详情)
- 源/变换/汇操作 → Audit (成功/失败记录)

### PipelineMetrics (管道指标) (已实现)

```rust
pub struct PipelineMetrics {
    pub messages_sent: AtomicU64,      // 源发送的总消息数
    pub messages_received: AtomicU64,  // 汇接收的总消息数
    pub messages_dropped: AtomicU64,   // 丢弃的总消息数 (缓冲区溢出)
    pub errors: AtomicU64,             // 总处理错误数
    pub dlq_sent: AtomicU64,           // 发送到 DLQ 的总消息数
    pub audit_dropped: AtomicU64,      // 丢弃的审计记录数
}
```

通过 `Engine::metrics()` 获取当前值的快照。

## 节点类型

### Sources (源)

| 类型          | 描述              | 关键配置                     | 状态   |
| ------------- | ----------------- | ---------------------------- | ------ |
| `http_client` | HTTP 轮询         | urls, interval, headers, auth | 已实现 |
| `http_server` | HTTP 推送/webhook | bind, path, auth             | 已实现 |
| `sql`         | SQL 轮询          | connection, query            | 已实现 |
| `file`        | 文件监听          | path, mode                   | 已实现 |
| `redis`       | Redis 键轮询      | url, key, interval           | 已实现 |

#### Internal Channel Schemas (内部通道结构)

内部通道具有固定 ID 和 payload 结构：

| 通道 ID              | 数据结构  | 描述                      |
| ------------------- | --------- | ------------------------- |
| `internal::dlq`     | `Message` | 处理失败的原始消息        |
| `internal::event`   | `Event`   | 结构化的错误/事件信息     |
| `internal::audit`   | `Audit`   | 审计记录                  |
| `internal::notify`  | `Notify`  | 通知载荷                  |
| `internal::metric`  | `Metric`  | 运行时指标                |

**Event 结构**:

```rust
pub struct Event {
    pub name: String,                        // 事件名称/类型
    pub payload: serde_json::Value,          // 事件数据
    pub labels: HashMap<String, String>,     // 键值标签
    pub timestamp: i64,                      // 时间戳 (ms)
}
```

**Audit 结构**:

```rust
pub struct Audit {
    pub node_id: String,
    pub node_type: String,                    // source | transform | sink
    pub operation: String,
    pub status: AuditStatus,                  // Success | Failure
    pub message_id: Option<String>,
    pub duration_ms: u64,
    pub error: Option<String>,
    pub labels: HashMap<String, String>,
    pub timestamp: i64,
}
```

内部通道在 `pipeline.internal` 下配置，不需要作为节点声明。

### Transforms (变换)

变换使用多步骤管道架构。每个变换包含零个或多个按顺序执行的步骤。

| 步骤类型  | 描述                 | I/O 比率 | 状态   |
| --------- | -------------------- | -------- | ------ |
| `filter`  | 条件过滤             | 1:0/1    | 已实现 |
| `compute` | 数学表达式计算       | 1:1      | 已实现 |
| `remap`   | 字段映射             | 1:1      | 已实现 |
| `split`   | 拆分 1 到 N 条消息   | 1:N      | 已实现 |
| `switch`  | 按条件路由到不同目标 | 1:1      | 已实现 |

**配置示例**:

```yaml
transforms:
  - id: process_data
    to: [sink]
    steps:
      # 步骤 1: 重映射字段
      - type: remap
        config:
          mappings:
            # 从源路径提取
            - from: "$.data.user_id"
              to: "$.user_id"
            # 静态值赋值
            - value: "processed"
              to: "$.status"
            # 带插值的模板字符串
            - from: "User: {{ $.data.name }} (ID: {{ $.data.user_id }})"
              to: "$.description"
          keep_unmapped: false

      # 步骤 2: 过滤 (单个条件)
      - type: filter
        config:
          field: "$.status"
          operator: eq
          value: "active"

      # 步骤 2 替代方案: 过滤 (多个条件)
      - type: filter
        config:
          mode: and # 或 "or"
          conditions:
            - field: "$.status"
              operator: eq
              value: "active"
            - field: "$.score"
              operator: ge
              value: 50
```

**过滤器操作符**:

| 操作符     | 描述             |
| ---------- | ---------------- |
| `eq`       | 等于             |
| `ne`       | 不等于           |
| `gt`       | 大于             |
| `ge`       | 大于或等于       |
| `lt`       | 小于             |
| `le`       | 小于或等于       |
| `abs_gt`   | 绝对值大于       |
| `abs_ge`   | 绝对值大于或等于 |
| `abs_lt`   | 绝对值小于       |
| `abs_le`   | 绝对值小于或等于 |
| `contains` | 字符串包含       |
| `matches`  | 正则匹配         |

### Sinks (汇)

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

每个 Sink 都有独立通道，可配置 `channel_size`。

## 死信队列 (DLQ) (已实现)

处理错误会自动路由到内部通道：

```text
┌─────────┐     ┌───────────┐     ┌──────┐
│ Source  │────▶│ Transform │────▶│ Sink │
└────┬────┘     └─────┬─────┘     └───┬──┘
     │                │ error         │ error
     │                ├───────────────┤
     │                │               │
     │                ▼               ▼
     │      ┌─────────────────┐ ┌──────────────────┐
     │      │ internal::dlq   │ │ internal::event  │
     │      │  (original msg) │ │  (error details) │
     │      └─────────────────┘ └──────────────────┘
     │
     └─────▶ internal::event (error details only)
```

**路由行为**:

- 变换/汇错误 → DLQ (原始消息) + Event (错误详情)
- 缓冲区溢出 → Event (错误详情) + Notify (用户警报)

`internal::dlq` 通道可以连接到任何汇/变换进行自定义处理：

```yaml
pipeline:
  internal:
    dlq:
      to: [dlq_to_file]
  transforms:
    - id: dlq_to_file
      to: [dlq_file]

  sinks:
    - id: dlq_file
      type: file
      config:
        path: "./dead_letters.jsonl"
```

### 循环预防

源自 `internal::dlq` 的消息在失败时不会重新路由到 DLQ，以防止无限循环。消息元数据中的 `chain_depth` 字段提供了额外的保护（最大深度: 8）。

### 丢弃行为

所有节点通道均为有界队列。当目标通道已满时，消息会被丢弃并记录警告，
`messages_dropped` 计数递增，同时可能产生内部事件用于可观测性。
当目标通道已关闭时，消息会被丢弃并记录 debug 日志。

## 核心 Traits

```rust
use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::message::{Message, SharedMessage};
use crate::sink::SinkDecision;
use crate::source::MessageSender;

// Source: 生产消息 (通过 MessageSender + mpsc 目标扇出)
#[async_trait]
pub trait Source: Send + Sync {
    fn id(&self) -> &str;
    async fn run(
        &self,
        sender: MessageSender,
        shutdown: broadcast::Receiver<()>,
    ) -> Result<()>;
}

// Transform: 处理消息 (1:n)
#[async_trait]
pub trait Transform: Send + Sync {
    fn id(&self) -> &str;
    async fn process(&self, msg: Message) -> Result<Vec<Message>>;
}

// Sink: 消费消息
#[async_trait]
pub trait Sink: Send + Sync {
    fn id(&self) -> &str;
    async fn process(&self, msg: SharedMessage) -> Result<SinkDecision>;
}
```
