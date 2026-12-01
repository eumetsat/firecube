# Metrics

Use metrics when you need counts, durations, throughput, storage failures, or
small product-specific measurements from a Firecube run.

Firecube is a batch CLI, so it does not expose a `/metrics` endpoint. It buffers
metrics while the command runs and pushes the final snapshot to Prometheus
Pushgateway at the end when a Pushgateway is configured.

## Enable Metrics

Set the Pushgateway URL before running Firecube:

```bash
export FIRECUBE_PUSHGATEWAY_URL="http://localhost:9091"
```

Or set it in `~/.config/firecube/config.toml`:

```toml
[metrics]
pushgateway_url = "http://localhost:9091"
```

If no Pushgateway is configured, the command still runs. Metrics are just not
pushed.

Disable metric pushing for an environment:

```bash
export FIRECUBE_METRICS_DISABLED=true
```

## What Firecube Emits

The engine emits standard run metrics automatically: batch counts, file counts,
pipeline timing, storage timing, validation timing, error counts, and related
run-summary signals.

Plugin code should not emit those engine-owned metrics manually. Plugin metrics
should be product-specific values that the engine cannot infer, such as records
extracted, detections found, scenes parsed, or domain-specific quality counters.

## Metric Kinds

A counter holds a value that increases during a run, such as files parsed. A
gauge holds a current value, such as a size or a duration. Put the unit in the
metric name, for example `_seconds`, `_bytes` or `_rows`. The
[Observability Reference](../../reference/observability.md#metric-kinds) lists
the kinds and the name rules.

## Plugin Metrics

A plugin emits its own metrics through `ctx.telemetry`. See
[Plugin Observability](../../guides/plugins/observability.md) for the plugin
rules and an example.

## Labels

A metadata key becomes a Prometheus label only when the key is in the label
allowlist. Operators can extend the allowlist in the config file or the
environment. See the [Observability Reference](../../reference/observability.md#labels)
for the labels and the allowlist. See
[Plugin Observability](../../guides/plugins/observability.md) for the
cardinality rule.

## Standard Run Metrics

The [Observability Reference](../../reference/observability.md#standard-run-metrics)
lists every standard run metric with its kind.

## Next Steps

- **[Observability Reference](../../reference/observability.md)** — complete metric, label, grouping, and environment-variable reference
- **[Add Plugin Telemetry](../../guides/plugins/observability.md)** — add one custom metric to a plugin
- **[Logs](logs.md)** — structured logs and stdout/stderr behavior
- **[Traces](traces.md)** — OTLP setup and span correlation
