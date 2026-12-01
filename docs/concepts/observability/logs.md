# Logs

Operators who collect logs from a command read this page to learn where Firecube writes logs. It also states what a log line holds and what it leaves out. After it, you can tell logs from command output and join a log line to a trace.

Firecube logs to stderr. Command output, including JSON manifests and table
output, goes to stdout.

## Formats

Firecube writes JSON logs by default. A plain format exists for local debugging.
To choose the format and the level, see
[Set The Log Format](../../operations/enable-observability.md#set-the-log-format).
The [Log Fields](../../reference/observability.md#log-fields) table lists the
JSON fields.

When a log line is emitted inside an active trace span, `trace_id` and `span_id`
are populated. Use those fields to join logs with traces in your observability
backend. The plain format carries no trace fields, so keep the JSON format for that join.

## Progress Logs

Firecube prints coarse pipeline progress lines during an ingest. The option
`no_progress=true` suppresses them. It does not suppress all INFO logs. Direct
parallel Zarr evidence logs are still emitted because they are operational
evidence, not progress noise.

## Plugin Logging Rules

Plugins must not configure logging handlers (`basicConfig`, `dictConfig`,
`addHandler`, `setLevel`). Firecube CLI configures logging before plugin code
runs. See [Add Plugin Telemetry](../../guides/plugins/observability.md) for
the full logging boundary.

## Next Steps

- **[Enable Observability](../../operations/enable-observability.md)** — set the log format and level
- **[Metrics](metrics.md)** — end-of-run metrics
- **[Traces](traces.md)** — what a trace shows
- **[Observability Reference](../../reference/observability.md)** — complete observability surface
