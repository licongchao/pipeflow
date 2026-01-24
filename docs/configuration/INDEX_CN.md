# 配置参考

[English](INDEX.md)

本目录提供了 Pipeflow 节点的详细配置参数。

## 快速导航

| 我想要配置...                    | 查看                                 |
| -------------------------------- | ------------------------------------ |
| **变量** (`${...}`, `$ENV:...`)  | [SYNTAX_CN.md](SYNTAX_CN.md)         |
| **源** (Source, 输入)            | [SOURCES_CN.md](SOURCES_CN.md)       |
| **变换** (Transform, 处理步骤)   | [TRANSFORMS_CN.md](TRANSFORMS_CN.md) |
| **汇** (Sink, 输出目标)          | [SINKS_CN.md](SINKS_CN.md)           |
| **内部通道** (audit/event/metric) | [SYSTEM_CN.md](SYSTEM_CN.md)         |
| **系统** (API, 日志, 全局默认值) | [SYSTEM_CN.md](SYSTEM_CN.md)         |

## 配置模型

Pipeflow 管道在 YAML 文件（或多个文件）中定义。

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
