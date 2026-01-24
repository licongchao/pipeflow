# Transform Configuration

[中文](TRANSFORMS_CN.md)

## Common Transform Options

| Parameter      | Default | Description                                                  |
| -------------- | ------- | ------------------------------------------------------------ |
| `to`           | —       | Required list of downstream targets (transforms, sinks, or internal channels) |
| `channel_size` | —       | Optional channel buffer size override                        |
| `steps`        | `[]`    | Ordered list of steps                                        |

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

---

## Switch Step

Route a message to different targets based on conditions. Each route uses the same condition
schema as the `filter` step.

Note: `routes[*].to` and `default_to` must be subsets of the transform’s top-level `to` list.

| Parameter    | Default | Description                              |
| ------------ | ------- | ---------------------------------------- |
| `routes`     | —       | List of routes (evaluated in order)      |
| `default_to` | —       | Optional fallback targets if none match  |

`routes` item fields:

| Field | Default | Description                                  |
| ----- | ------- | -------------------------------------------- |
| `when`| —       | Filter condition object (same as `filter`)   |
| `to`  | —       | Target list for this route                   |
