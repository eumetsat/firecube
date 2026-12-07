# Logs

Operators learn here where logs go, which formats exist and how a log line joins a trace.

Firecube writes log lines to stderr while the command runs. The result of the command, such as the JSON manifest of an ingest, goes to stdout. Every command group of the CLI configures logging before its first line.

## Streams And Trace Fields

A log line written inside an active span carries the `trace_id` and the `span_id` of that span. Outside a span, both fields are empty strings. Search the trace ID in the trace backend to find the spans of the line.

The figure shows the two streams and the join from a log line to a span.

<figure markdown="span">
  ![The result goes to stdout. Log lines go to stderr. The trace ID of a log line matches a span.](../../assets/images/firecube-log-streams-light.svg#only-light){ width="860" }
  ![The result goes to stdout. Log lines go to stderr. The trace ID of a log line matches a span.](../../assets/images/firecube-log-streams-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Command output and logs use separate streams. The trace fields of a JSON log line point at the active span.</figcaption>
</figure>

## Formats

Firecube writes JSON by default. The environment variable `FIRECUBE_LOG_FORMAT` selects the format, and `FIRECUBE_LOG_LEVEL` selects the level. The default level is `INFO`.

| Format | Line shape | Time stamp | Trace fields |
|---|---|---|---|
| `json` | One JSON object for each line. | UTC, in `asctime`. | `trace_id` and `span_id`. |
| `plain` | `[time] [level] [logger:line] message`. | Local time. | None. |

[Log Fields](../../reference/observability.md#log-fields) lists the JSON fields.

The excerpt shows the first two stderr lines of one ingest of the example plugin, in the default format.

```text
{"asctime":"2026-12-04T08:39:58Z","hostname":"worker-1","process":3289174,"thread":274143321077536,"name":"firecube.ingestor.quickstart_plugin","filename":"resume_guard.py","lineno":150,"level":"INFO","trace_id":"02874850f4bf42911f2fa4ad0b79fa96","span_id":"e6ec6854589a2314","message":"resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=quickstart_plugin"}
{"asctime":"2026-12-04T08:39:58Z","hostname":"worker-1","process":3289174,"thread":274143321077536,"name":"firecube.ingestor.quickstart_plugin","filename":"base.py","lineno":636,"level":"INFO","trace_id":"02874850f4bf42911f2fa4ad0b79fa96","span_id":"e6ec6854589a2314","message":"Found 4 files"}
```

The next excerpt shows the first two lines of a second ingest with `FIRECUBE_LOG_FORMAT=plain`.

```text
[09:39:59] [INFO] [firecube.ingestor.quickstart_plugin:150] resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=quickstart_plugin
[09:39:59] [INFO] [firecube.ingestor.quickstart_plugin:636] Found 4 files
```

## Progress Logs

An ingest prints coarse progress lines. `--option no_progress=true` suppresses them. Other `INFO` lines and the evidence lines of parallel Zarr writes still print.

## Plugin Loggers

A plugin writes to a module logger and never configures a handler. [Add Plugin Telemetry](../../guides/plugins/observability.md) states the rule.

!!! note "Limits"
    - Only the `json` format carries trace fields. Use it when you join logs with traces.
    - Only the CLI configures logging. A Python program that uses [`Product`][firecube.Product] sets up its own handlers.

## What's Next

- **Task:** [Choose A Log Format](../../operations/choose-a-log-format.md) sets the format and the level.
- **Task:** [Add Plugin Telemetry](../../guides/plugins/observability.md) states the logging rules for plugin code.
- **Next concept:** [Traces](traces.md) explains the spans that `trace_id` and `span_id` point to.
- **Reference:** [Observability Reference](../../reference/observability.md) lists the log fields.
