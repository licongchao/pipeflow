# 源配置 (Source Configuration)

[English](SOURCES.md)

## 通用源配置

| 参数  | 默认值 | 描述 |
| ----- | ------ | ---- |
| `to`  | —      | 必填下游目标列表（Transform/Sink/Internal） |
| `ttl` | —      | 可选 TTL 值（字符串或数字），写入 `$META.ttl` 供下游使用；`0` 表示不设置过期 |

这些字段与 `id`、`type` 同级（不在 `config` 内）。

## File Source (文件源)

| 参数       | 默认值 | 描述                                         |
| ---------- | ------ | -------------------------------------------- |
| `path`     | —      | 读取文件的路径                               |
| `mode`     | `tail` | `tail` (追加/跟随) 或 `oneshot` (一次性读取) |
| `interval` | `1s`   | `tail` 模式的轮询间隔                        |

## Redis Source (Redis 源)

| 参数         | 默认值 | 描述                                                                   |
| ------------ | ------ | ---------------------------------------------------------------------- |
| `url`        | —      | Redis 连接 URL                                                         |
| `key`        | —      | 获取的键                                                               |
| `mode`       | `poll` | `poll` 或 `oneshot`                                                    |
| `interval`   | `5s`   | 轮询间隔 (仅用于 `poll` 模式)                                          |
| `schedule`   | —      | Cron 表达式 (5 或 6 个字段; 5 字段默认秒为 `0`); 设置时忽略 `interval` |
| `parse_json` | `true` | 尽可能解析 JSON 值                                                     |

## HTTP Client Source (HTTP 客户端源)

| 参数               | 默认值 | 描述                                                                                                              |
| ------------------ | ------ | ----------------------------------------------------------------------------------------------------------------- |
| `urls`             | —      | 目标 URL 对象列表                                                                                                  |
| `interval`         | `60s`  | 未设置 `schedule` 时的轮询间隔                                                                                    |
| `schedule`         | —      | Cron 表达式 (5 或 6 个字段; 5 字段默认秒为 `0`, 例如 `0 0 * * *` 表示每天 00:00, 本地时间); 设置时忽略 `interval` |
| `method`           | `GET`  | HTTP 方法 (`GET`, `POST`, `PUT`, `DELETE`)                                                                        |
| `headers`          | `{}`   | 可选请求头                                                                                                        |
| `error_body_limit` | `2048` | 包含在错误中的最大错误响应体长度                                                                                  |
| `auth`             | —      | 可选认证配置 (见 HTTP Auth 部分)                                                                                  |
| `expect_status`    | —      | 可选的接受状态码列表                                                                                              |
| `expect_body`      | —      | 可选的响应体验证规则                                                                                              |
| `retry`            | —      | 可选重试策略；未设置时继承 `system.retry`                                                                         |

每个 interval/schedule 周期会请求全部 URL，并为每个 URL 发送一条消息。消息会附带 `$META.tags.name` 和 `$META.tags.url` 以便区分来源。

`urls` 中每个对象支持:

| 字段 | 描述                         |
| ---- | ---------------------------- |
| name | 端点名称 (必填)              |
| url  | 目标 URL (必填)              |

`expect_body` 支持:

| 字段           | 默认值 | 描述                           |
| -------------- | ------ | ------------------------------ |
| `path`         | —      | JSONPath 提取值                |
| `eq`           | —      | 期望值 (需要 `path`)           |
| `ne`           | —      | 不等于值 (需要 `path`)         |
| `contains`     | —      | 响应体必须包含此关键字         |
| `not_contains` | —      | 响应体必须 **不** 包含此关键字 |

`retry` 支持:

| 字段             | 默认值 | 描述                   |
| ---------------- | ------ | ---------------------- |
| `max_retries`    | `3`    | 最大重试次数           |
| `initial_delay`  | `1s`   | 首次重试前的延迟       |
| `max_delay`      | `30s`  | 重试间隔的最大延迟     |
| `backoff_factor` | `2.0`  | 指数退避系数 (>= 1.0)  |

## HTTP Server Source (HTTP 服务端源)

| 参数   | 默认值 | 描述                             |
| ------ | ------ | -------------------------------- |
| `bind` | —      | 绑定地址                         |
| `path` | `/`    | 请求路径                         |
| `auth` | —      | 可选认证配置 (见 HTTP Auth 部分) |

## SQL Source (SQL 源)

| 参数         | 默认值   | 描述                                                                              |
| ------------ | -------- | --------------------------------------------------------------------------------- |
| `driver`     | `sqlite` | `sqlite` 或 `postgres`                                                            |
| `connection` | —        | 连接字符串或 SQLite 路径                                                          |
| `query`      | —        | 执行的查询                                                                        |
| `interval`   | `60s`    | 未设置 `schedule` 时的轮询间隔                                                    |
| `schedule`   | —        | Cron 表达式 (5 或 6 个字段; 5 字段默认秒为 `0`); 设置时忽略 `interval` (本地时间) |

## HTTP Auth (HTTP 认证)

`http_client` 源/汇和 `http_server` 源共享 `auth` 块。

| 类型      | 参数                   | 描述            |
| --------- | ---------------------- | --------------- |
| `basic`   | `username`, `password` | HTTP Basic 认证 |
| `bearer`  | `token`                | Bearer Token 头 |
| `api_key` | `header`, `key`        | 自定义头 键/值  |
| `header`  | `name`, `value`        | 通用头 键/值    |
