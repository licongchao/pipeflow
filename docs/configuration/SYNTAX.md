# Variable Syntax

[中文](SYNTAX_CN.md)

Pipeflow supports multiple variable syntaxes, processed at different stages:

| Syntax Type               | Format        | Processed At | Description                                                       |
| :------------------------ | :------------ | :----------- | :---------------------------------------------------------------- |
| **Environment Variables** | `${VAR}`      | Config Load  | Replaced with OS environment variable values in any config field. |
| **Value Env Variables**   | `$ENV:VAR`    | Compile Time | Environment variables in value expressions (transforms/sinks).    |
| **Message Metadata**      | `$META.field` | Runtime      | Access message metadata fields in value expressions.              |
| **Built-in Variables**    | `$VAR`        | Runtime      | Dynamic values injected by the engine (e.g. `$UUID`, `$NOW`).     |
| **JSONPath**              | `$.field`     | Runtime      | Extracts data from the message payload.                           |

## 1. Environment Variables (`${...}`)

Used for credentials and configuration values in any config field.

- **Syntax**: `${VAR_NAME}` or `${VAR_NAME:-default}`
- **Scope**: Any configuration value (URLs, credentials, paths, etc.)
- **Processed**: Before YAML parsing
- **Example**: `url: "${API_URL}"`

## 2. Value Environment Variables (`$ENV:...`)

Used in value expressions (transform remap mappings, sink column values) to access environment variables.

- **Syntax**: `$ENV:VAR_NAME` or `$ENV:VAR_NAME:-default`
- **Scope**: Value expressions only (`from` field in mappings/columns)
- **Processed**: When pipeline is compiled (value is resolved once at startup)
- **Examples**:
  - `from: "$ENV:DEPLOYMENT_ENV"` → Use env var value
  - `from: "$ENV:LOG_LEVEL:-info"` → Use default if not set
  - `from: "Env: {{ $ENV:APP_NAME:-unknown }}"` → In templates

## 3. Message Metadata (`$META...`)

Used in value expressions to access message metadata fields.

- **Syntax**: `$META.field_name` or `$META.tags.key`
- **Scope**: Value expressions only
- **Available fields**:
  - `$META.id` → Message UUID (string)
  - `$META.timestamp` → Unix timestamp in milliseconds (number)
- `$META.source_node` → Source node ID (string)
- `$META.correlation_id` → Correlation UUID if set (string or null)
- `$META.chain_depth` → Processing chain depth (number)
- `$META.ttl` → Source TTL value if set (string or number, null when missing)
- `$META.tags.{key}` → Custom tag value (string or null)
- **Examples**:
  - `from: "$META.source_node"` → Get source node ID
  - `from: "Source: {{ $META.source_node }}"` → In templates

## 4. Built-in Variables (`$...`)

Used in transforms and sinks to access system-generated values.

- **Syntax**: `$VAR_NAME` (no braces)
- **Examples**:
  - `$UUID`: Unique message ID (UUIDv7)
  - `$NOW`: Current timestamp (ISO8601, second precision)
  - `$DATE`: Current date (`YYYY-MM-DD`)
  - `$TIMESTAMP`: Unix timestamp (milliseconds)
  - `$SOURCE_ID`: Source identifier
  - `$MSG_ID`: Message identifier

## 5. JSONPath (`$. ...`)

Used to extract data from the message payload.

- **Syntax**: `$.path.to.field` or `$['path']['to']['field']`
- **Examples**: `$.user.id`, `$.items[0].name`
