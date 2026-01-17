# 变量语法 (Variable Syntax)

[English](SYNTAX.md)

Pipeflow 支持多种变量语法，在不同阶段进行处理：

| 语法类型       | 格式          | 处理阶段   | 描述                                       |
| :------------- | :------------ | :--------- | :----------------------------------------- |
| **环境变量**   | `${VAR}`      | 加载配置时 | 在任何配置字段中替换为操作系统环境变量值。 |
| **值环境变量** | `$ENV:VAR`    | 编译时     | 值表达式（变换/汇）中的环境变量。          |
| **消息元数据** | `$META.field` | 运行时     | 在值表达式中访问消息元数据字段。           |
| **内置变量**   | `$VAR`        | 运行时     | 引擎注入的动态值（例如 `$UUID`, `$NOW`）。 |
| **JSONPath**   | `$.field`     | 运行时     | 从消息负载中提取数据。                     |

## 1. 环境变量 (`${...}`)

用于任何配置字段中的凭据和配置值。

- **语法**: `${VAR_NAME}` 或 `${VAR_NAME:-default}`
- **作用域**: 任何配置值（URL、凭据、路径等）
- **处理时机**: YAML 解析之前
- **示例**: `url: "${API_URL}"`

## 2. 值环境变量 (`$ENV:...`)

用于值表达式（变换重映射的 `mappings`，汇的 `columns`）中访问环境变量。

- **语法**: `$ENV:VAR_NAME` 或 `$ENV:VAR_NAME:-default`
- **作用域**: 仅值表达式（映射/列中的 `from` 字段）
- **处理时机**: 管道编译时（启动时解析一次）
- **示例**:
  - `from: "$ENV:DEPLOYMENT_ENV"` → 使用环境变量值
  - `from: "$ENV:LOG_LEVEL:-info"` → 如果未设置则使用默认值
  - `from: "Env: {{ $ENV:APP_NAME:-unknown }}"` → 在模板中使用

## 3. 消息元数据 (`$META...`)

用于值表达式中访问消息元数据字段。

- **语法**: `$META.field_name` 或 `$META.tags.key`
- **作用域**: 仅值表达式
- **可用字段**:
  - `$META.id` → 消息 UUID (字符串)
  - `$META.timestamp` → Unix 时间戳 (毫秒, 数字)
- `$META.source_node` → 源节点 ID (字符串)
- `$META.correlation_id` → 关联 UUID（如果设置）(字符串或 null)
- `$META.chain_depth` → 处理链深度 (数字)
- `$META.ttl` → 源 TTL 值（如果设置）(字符串或数字，缺失为 null)
- `$META.tags.{key}` → 自定义标签值 (字符串或 null)
- **示例**:
  - `from: "$META.source_node"` → 获取源节点 ID
  - `from: "Source: {{ $META.source_node }}"` → 在模板中使用

## 4. 内置变量 (`$...`)

用于变换和汇中访问系统生成的值。

- **语法**: `$VAR_NAME` (无花括号)
- **示例**:
  - `$UUID`: 唯一消息 ID (UUIDv7)
  - `$NOW`: 当前时间戳 (ISO8601, 秒级精度)
  - `$DATE`: 当前日期 (`YYYY-MM-DD`)
  - `$TIMESTAMP`: Unix 时间戳 (毫秒)
  - `$SOURCE_ID`: 源标识符
  - `$MSG_ID`: 消息标识符

## 5. JSONPath (`$. ...`)

用于从消息负载中提取数据。

- **语法**: `$.path.to.field` 或 `$['path']['to']['field']`
- **示例**: `$.user.id`, `$.items[0].name`
