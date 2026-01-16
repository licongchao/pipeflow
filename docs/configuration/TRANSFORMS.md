# Transform Configuration

[中文](TRANSFORMS_CN.md)

## Compute Step

| Parameter    | Default | Description                                                                |
| ------------ | ------- | -------------------------------------------------------------------------- |
| `expression` | —       | Math expression (supports `+`, `-`, `*`, `/`, `( )`, values, and JSONPath) |
| `output`     | —       | JSONPath to write result to                                                |
| `precision`  | —       | Optional decimal places to round to                                        |

## Hash Step

| Parameter  | Default | Description      |
| ---------- | ------- | ---------------- |
| `mappings` | —       | List of mappings |

`mappings` item fields:

| Field   | Default | Description                             |
| ------- | ------- | --------------------------------------- |
| `algo`  | —       | Hash algorithm: `md5`, `sha1`, `sha256` |
| `from`  | —       | Source field JSONPath or template       |
| `value` | —       | Static value (alternative to `from`)    |
| `to`    | —       | Target field JSONPath                   |

## Split Step

| Parameter | Default | Description                                             |
| --------- | ------- | ------------------------------------------------------- |
| `source`  | —       | JSONPath to array field (Array Iteration mode)          |
| `fields`  | —       | Field mappings for each element (Array Iteration mode)  |
| `outputs` | —       | List of static output definitions (Static Outputs mode) |

**Array Iteration Mode** (`source` + `fields`):
Iterates over an array found at `source`. For each element, creates a new message with fields mapped by `fields`.
Source fields in `fields` map are relative to the array element. Use `$$` to access root document.

**Static Outputs Mode** (`outputs`):
Creates N messages based on the list of outputs. Each output definition is a map of field names to values (constants or JSONPaths).
