# Pipeflow 代码导航指南

[English](PROJECT_IMPL.md)

本指南帮助开发者快速理解代码结构。架构详情请参阅见 [DESIGN_CN.md](DESIGN_CN.md)。关于配置参考，见 [configuration/INDEX_CN.md](configuration/INDEX_CN.md)。

## 目录结构

```text
src/
├── lib.rs              # 库入口，公共 API 导出
├── main.rs             # CLI 入口点
├── config/             # YAML 解析，DAG 验证
├── engine.rs           # 核心调度器，节点生命周期
├── error.rs            # 错误类型和工厂方法
├── api.rs              # 管理 API 端点
├── common/
│   ├── message.rs      # Message 结构体，SharedMessage
│   ├── types.rs        # Event、Audit、Notify 类型
│   └── http.rs         # HTTP 认证辅助函数
├── source/             # 数据生产者
├── transform/          # 数据处理器
└── sink/               # 数据消费者
```

## 关键入口点

| 任务                  | 从这里开始                                  |
| --------------------- | ------------------------------------------- |
| 理解消息流            | `src/engine.rs` → `run()` 方法              |
| 添加新 Source         | `src/source/mod.rs` → 实现 `Source` trait   |
| 添加新 Sink           | `src/sink/mod.rs` → 实现 `Sink` trait       |
| 添加新 Transform 步骤 | `src/transform/step.rs` → 实现 `Step` trait |
| 修改配置验证          | `src/config/mod.rs` → `validate()` 方法     |

## 组件模式

所有 Source、Sink 和 Transform 遵循此模式：

```rust
// 1. 带 serde 的配置结构体
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XxxConfig { ... }

// 2. 配置验证
impl XxxConfig {
    fn validate_and_normalize(&mut self) -> Result<()> { ... }
}

// 3. 实现结构体
pub struct Xxx { id: String, ... }

// 4. 带验证的构造函数
impl Xxx {
    pub fn new(id: impl Into<String>, config: XxxConfig) -> Result<Self> { ... }
}

// 5. Trait 实现
#[async_trait]
impl Source/Sink/Transform for Xxx { ... }
```

## 错误处理

使用 `crate::error::Error` 的工厂方法：

```rust
Error::config("message")     // 配置错误
Error::source("message")     // Source 执行错误
Error::sink("message")       // Sink 执行错误
Error::transform("message")  // Transform 处理错误
```

## 测试

```bash
cargo test --all-features              # 完整测试套件
cargo test --lib                       # 仅单元测试
cargo test --test http_to_file_test    # 单个集成测试
```

集成测试位于 `tests/` 目录，使用：

- `wiremock` 进行 HTTP 模拟
- `tempfile` 进行隔离的文件操作
- `common.rs` 提供共享测试工具
