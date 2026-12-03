# Metrics

If you operate Firecube or write a plugin, you learn which metrics a run emits and who owns them.

Use metrics when you need counts, durations, throughput, storage failures, or
small product-specific measurements from a Firecube run.

Firecube is a batch CLI, so it does not expose a `/metrics` endpoint. It buffers
metrics while the command runs. If a Pushgateway is configured, it pushes the final snapshot to Prometheus
Pushgateway at the end. A scrape interval can miss a short command.

To configure the push, see
[Enable Observability](../../operations/enable-observability.md#send-metrics-to-a-pushgateway).

The `[metrics]` table of the config file accepts two keys, `pushgateway_url` and `label_allowlist`. If no Pushgateway URL is set, Firecube pushes nothing. The example sets `pushgateway_url` in a config file and runs one ingest of the test plugin `e2e_zarr`. A local HTTP listener on port 9391 stands in for the Pushgateway. It is not a Pushgateway. It records each request in `push.log`, so the example shows the request that Firecube sends.

```toml
[metrics]
pushgateway_url = "http://127.0.0.1:9391"
```

```bash
export FIRECUBE_CONFIG=/data/products/cfg/config.toml
firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/mt1.zarr \
  --product-name e2e_zarr \
  --write-mode direct > result.json 2> job.log
echo "exit code: $?"
head -n 1 push.log
grep '^# TYPE' push.log | head -n 4
```

The request is one `PUT` to the grouping path of the run. The body is in the Prometheus text format and holds 48 `# TYPE` lines. The output lists the first four. `FIRECUBE_CONFIG` selects the config file, as [Configuration Reference](../../reference/config.md) states.

```text
exit code: 0
PUT /metrics/job/firecube/instance/host/plugin/e2e_zarr/product/e2e_zarr
# TYPE firecube_process_memory_peak_rss_bytes gauge
# TYPE firecube_pipeline_workers gauge
# TYPE firecube_pipeline_batch_size gauge
# TYPE firecube_pipeline_batches_total counter
```

## Engine Metrics

The engine emits the standard run metrics automatically. They are batch counts, file counts,
timings of the pipeline, storage and validation, error counts, and related
run-summary signals.

Plugin code must not emit those engine-owned metrics manually. Plugin metrics
are product-specific values that the engine cannot infer. Examples are records
extracted, detections found, scenes parsed, or domain-specific quality counters.

## Metric Kinds

A counter holds a value that increases during a run, such as files parsed. A
gauge holds a current value, such as a size or a duration. Put the unit in the
metric name, for example `_seconds`, `_bytes` or `_rows`. The
[Observability Reference](../../reference/observability.md#metric-kinds) lists
the kinds and the name rules.

## Plugin Metrics

A plugin emits its own metrics through `ctx.telemetry`. See
[Add Plugin Telemetry](../../guides/plugins/observability.md) for the plugin
rules and an example.

## Labels

A metadata key becomes a Prometheus label only when the key is in the label
allowlist. Operators can extend the allowlist in the config file or the
environment. See the [Observability Reference](../../reference/observability.md#labels)
for the labels and the allowlist. See
[Add Plugin Telemetry](../../guides/plugins/observability.md) for the
cardinality rule.

## Standard Run Metrics

The [Observability Reference](../../reference/observability.md#standard-run-metrics)
lists every standard run metric with its kind.

## Next Steps

- **Task:** [Enable Observability](../../operations/enable-observability.md) pushes metrics to a Pushgateway.
- **Task:** [Add Plugin Telemetry](../../guides/plugins/observability.md) adds one custom metric to a plugin.
- **Next concept:** [Logs](logs.md) explains structured logs and the split of stdout and stderr.
- **Next concept:** [Traces](traces.md) explains the spans of a run.
- **Reference:** [Observability Reference](../../reference/observability.md) lists every metric, label, grouping key and environment variable.
