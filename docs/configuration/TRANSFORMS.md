# Transform Configuration

[中文](TRANSFORMS_CN.md)

## Filter Step

Conditionally pass or filter out messages based on field conditions.

| Parameter    | Default | Description                              |
| ------------ | ------- | ---------------------------------------- |
| `field`      | —       | JSONPath to field (single condition)     |
| `operator`   | `eq`    | Comparison operator                      |
| `value`      | —       | Expected value                           |
| `mode`       | `and`   | `and` or `or` (multiple conditions)      |
| `conditions` | —       | List of conditions (multiple conditions) |

**Single condition** syntax:

```yaml
- type: filter
  config:
    field: "$.status"
    operator: eq
    value: "active"
```

**Multiple conditions** syntax:

```yaml
- type: filter
  config:
    mode: and # or "or"
    conditions:
      - field: "$.status"
        operator: eq
        value: "active"
      - field: "$.score"
        operator: ge
        value: 50
```

**Operators**:

| Operator   | Description                     |
| ---------- | ------------------------------- |
| `eq`       | Equal                           |
| `ne`       | Not equal                       |
| `gt`       | Greater than                    |
| `ge`       | Greater than or equal           |
| `lt`       | Less than                       |
| `le`       | Less than or equal              |
| `abs_gt`   | Absolute value greater than     |
| `abs_ge`   | Absolute value greater or equal |
| `abs_lt`   | Absolute value less than        |
| `abs_le`   | Absolute value less or equal    |
| `contains` | String contains substring       |
| `matches`  | Regex match                     |

---

## Remap Step

Transform message payload by remapping fields.

| Parameter       | Default | Description                                    |
| --------------- | ------- | ---------------------------------------------- |
| `mappings`      | —       | List of field mappings                         |
| `keep_unmapped` | `false` | Preserve unmapped fields from original payload |

`mappings` item fields:

| Field   | Default | Description                                                      |
| ------- | ------- | ---------------------------------------------------------------- |
| `from`  | —       | Source: JSONPath (`$.field`), template (`{{ $.x }}`), or text    |
| `value` | —       | Static value or built-in variable (takes precedence over `from`) |
| `to`    | —       | Target JSONPath                                                  |

**Built-in variables** (use in `value`):

| Variable     | Description              |
| ------------ | ------------------------ |
| `$UUID`      | Generate new UUIDv7      |
| `$NOW`       | ISO 8601 timestamp       |
| `$TIMESTAMP` | Unix timestamp (seconds) |
| `$SOURCE_ID` | Source node ID           |
| `$MSG_ID`    | Message ID               |

**Template syntax** (use in `from`):

```yaml
from: "Hello {{ $.name }}, ID: {{ $UUID }}"
```

---

## Window Step

Buffer messages and emit aggregated output on time/count triggers.

| Parameter      | Default       | Description                            |
| -------------- | ------------- | -------------------------------------- |
| `duration`     | —             | Time trigger (e.g., `30s`, `5m`, `1h`) |
| `size`         | —             | Count trigger (emit after N messages)  |
| `operation`    | `merge`       | `merge`, `average`, or `select_one`    |
| `strategy`     | `first`       | For `select_one`: `first` or `last`    |
| `field`        | `$.value`     | Field to average (for `average`)       |
| `max_messages` | `10000`       | Buffer capacity                        |
| `on_overflow`  | `drop_oldest` | `drop_oldest` or `error`               |

At least one of `duration` or `size` is required.

**Example**:

```yaml
- type: window
  config:
    duration: "5m"
    size: 100
    operation: average
    field: "$.price"
```

---

## Compute Step

Evaluate mathematical and logical expressions.

| Parameter    | Default | Description                                                          |
| ------------ | ------- | -------------------------------------------------------------------- |
| `expression` | —       | Expression (`+`, `-`, `*`, `/`, `==`, `!=`, `<>`, `&&`, `\|\|`, `!`) |
| `output`     | —       | JSONPath to write result to                                          |
| `precision`  | —       | Optional decimal places to round to                                  |

**Example**:

```yaml
- type: compute
  config:
    expression: "$.eth_price / $.btc_price"
    output: "$.eth_btc_ratio"
    precision: 6
```

---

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

---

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
