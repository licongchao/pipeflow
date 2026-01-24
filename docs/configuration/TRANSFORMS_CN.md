# 变换配置 (Transform Configuration)

[English](TRANSFORMS.md)

## 通用变换配置

| 参数           | 默认值 | 描述                                             |
| -------------- | ------ | ------------------------------------------------ |
| `to`           | —      | 必填下游目标列表（Transform/Sink/Internal）      |
| `channel_size` | —      | 可选通道缓冲大小覆盖                             |
| `steps`        | `[]`   | 步骤列表（按顺序执行）                           |

## Filter Step (过滤步骤)

基于字段条件选择性地通过或过滤消息。

| 参数         | 默认值 | 描述                   |
| ------------ | ------ | ---------------------- |
| `field`      | —      | 字段 JSONPath (单条件) |
| `operator`   | `eq`   | 比较运算符             |
| `value`      | —      | 期望值                 |
| `mode`       | `and`  | `and` 或 `or` (多条件) |
| `conditions` | —      | 条件列表 (多条件)      |

**单条件语法**:

```yaml
- type: filter
  config:
    field: "$.status"
    operator: eq
    value: "active"
```

**多条件语法**:

```yaml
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

**运算符**:

| 运算符     | 描述             |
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
| `contains` | 字符串包含子串   |
| `matches`  | 正则匹配         |

---

## Remap Step (重映射步骤)

通过重映射字段来转换消息负载。

| 参数            | 默认值  | 描述                         |
| --------------- | ------- | ---------------------------- |
| `mappings`      | —       | 字段映射列表                 |
| `keep_unmapped` | `false` | 是否保留原始负载中未映射字段 |

`mappings` 项字段:

| 字段    | 默认值 | 描述                                                |
| ------- | ------ | --------------------------------------------------- |
| `from`  | —      | 源: JSONPath (`$.field`)、模板 (`{{ $.x }}`) 或文本 |
| `value` | —      | 静态值或内置变量 (优先于 `from`)                    |
| `to`    | —      | 目标 JSONPath                                       |

**内置变量** (用于 `value`):

| 变量         | 描述             |
| ------------ | ---------------- |
| `$UUID`      | 生成新的 UUIDv7  |
| `$NOW`       | ISO 8601 时间戳  |
| `$TIMESTAMP` | Unix 时间戳 (秒) |
| `$SOURCE_ID` | 源节点 ID        |
| `$MSG_ID`    | 消息 ID          |

**模板语法** (用于 `from`):

```yaml
from: "你好 {{ $.name }}, ID: {{ $UUID }}"
```

---

## Compute Step (计算步骤)

计算数学和逻辑表达式。

| 参数         | 默认值 | 描述                                                             |
| ------------ | ------ | ---------------------------------------------------------------- |
| `expression` | —      | 表达式 (`+`, `-`, `*`, `/`, `==`, `!=`, `<>`, `&&`, `\|\|`, `!`) |
| `output`     | —      | 写入结果的 JSONPath                                              |
| `precision`  | —      | 可选的保留小数位数                                               |

**示例**:

```yaml
- type: compute
  config:
    expression: "$.eth_price / $.btc_price"
    output: "$.eth_btc_ratio"
    precision: 6
```

---

## Split Step (拆分步骤)

| 参数      | 默认值 | 描述                               |
| --------- | ------ | ---------------------------------- |
| `source`  | —      | 数组字段的 JSONPath (数组迭代模式) |
| `fields`  | —      | 每个元素的字段映射 (数组迭代模式)  |
| `outputs` | —      | 静态输出定义列表 (静态输出模式)    |

**数组迭代模式 (Array Iteration Mode)** (`source` + `fields`):
迭代 `source` 指向的数组。为每个元素创建一个新消息，字段由 `fields` 映射。
`fields` 映射中的源字段是相对于数组元素的。使用 `$$` 访问根文档。

**静态输出模式 (Static Outputs Mode)** (`outputs`):
基于输出列表创建 N 条消息。每个输出定义是一个字段名到值（常量或 JSONPath）的映射。

---

## Switch Step (路由步骤)

按条件将消息路由到不同目标。每个路由条件使用与 `filter` 相同的配置结构。

注意：`routes[*].to` 与 `default_to` 必须是变换顶层 `to` 列表的子集。

| 参数         | 默认值 | 描述                           |
| ------------ | ------ | ------------------------------ |
| `routes`     | —      | 路由列表（按顺序匹配）         |
| `default_to` | —      | 可选兜底目标（无匹配时使用）   |

`routes` 项字段:

| 字段  | 默认值 | 描述                                 |
| ----- | ------ | ------------------------------------ |
| `when`| —      | 条件配置（同 `filter`）              |
| `to`  | —      | 该路由的目标列表                      |
