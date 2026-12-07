# Metrics

Operators and plugin authors learn here which metrics an ingest emits and how they reach a Pushgateway.

Metrics answer how much work an ingest did and how each phase performed. A counter holds a value that only increases, such as files processed. A gauge holds a current value, such as a duration.

[Standard Run Metrics](../../reference/observability.md#standard-run-metrics) lists every metric that a run exposes, with its Prometheus name and its kind.

## Buffer And Push

Firecube buffers every metric in memory while the ingest runs. When the run ends, it pushes the buffer to a Prometheus Pushgateway in one request. A command that lasts seconds can fall between two scrapes. The push hands the numbers to a service that outlives the command.

The figure shows the push against the run and the scrapes of Prometheus.

<figure markdown="span">
  ![Firecube buffers metrics during the run. One request pushes them to the Pushgateway when the run ends. Prometheus scrapes the Pushgateway.](../../assets/images/firecube-metrics-push-light.svg#only-light){ width="860" }
  ![Firecube buffers metrics during the run. One request pushes them to the Pushgateway when the run ends. Prometheus scrapes the Pushgateway.](../../assets/images/firecube-metrics-push-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Firecube pushes one snapshot when the run ends. Prometheus scrapes the Pushgateway, which outlives the command.</figcaption>
</figure>

Firecube pushes metrics when a Pushgateway URL is set. `FIRECUBE_METRICS_DISABLED=true` stops the push where a URL is set. A failed push logs a warning and does not change the result of the ingest.

The sketch below sets `pushgateway_url` in the `[metrics]` table of a config file. A local HTTP listener on port 9391 stands in for the Pushgateway and records each request. The ingest ran with `FIRECUBE_CONFIG` set to the file.

```toml
[metrics]
pushgateway_url = "http://127.0.0.1:9391"
```

The listener recorded one `PUT` to a grouping path. The path names the job, the host, the plugin and the product. The body holds 48 metric declarations. The excerpt shows the request line and the first four declarations.

```text
PUT /metrics/job/firecube/instance/host/plugin/quickstart_plugin/product/quickstart_plugin
# TYPE firecube_process_memory_peak_rss_bytes gauge
# TYPE firecube_pipeline_workers gauge
# TYPE firecube_pipeline_batch_size gauge
# TYPE firecube_pipeline_batches_total counter
```

## Engine Metrics And Plugin Metrics

Each metric has one owner. The table names what each owner emits.

| Owner | Emits | When |
|---|---|---|
| The engine | The run summary: batches, files, bytes, durations, storage and control-plane counters, and the peak memory of the process. | Once, when the run ends. |
| A plugin | Product values that the engine cannot infer, such as detections found. | Through [`ctx.telemetry`][firecube.plugin_sdk.PluginContext.telemetry], at any point of a hook. |

Leave engine-owned metrics to Firecube. [Add Plugin Telemetry](../../guides/plugins/observability.md) states the plugin rules.

## Names And Kinds

Firecube adds the prefix `firecube_` to a name that lacks it. It adds `_total` to the name of a counter. Put the unit in the name, for example `_seconds`, `_bytes` or `_rows`.

## Labels

Every metric carries the labels `plugin`, `product`, `output_format` and `write_mode`. A metadata key becomes a further label only when the key is in the label allowlist. The defaults, the config file and the environment extend the allowlist. [Labels](../../reference/observability.md#labels) lists them and the value limits.

!!! note "Limits"
    - Only a command that reaches its cleanup pushes its metrics.
    - The Pushgateway keeps the last push of each grouping key. With the default grouping keys, two runs of one plugin and product on one host share a group. The later push replaces the earlier one. [Pushgateway Grouping](../../reference/observability.md#pushgateway-grouping) lists the keys.
    - Firecube pushes, and Prometheus scrapes the Pushgateway.

## What's Next

- **Task:** [Push Metrics To A Gateway](../../operations/push-metrics-to-a-gateway.md) sets the URL and checks the push.
- **Task:** [Add Plugin Telemetry](../../guides/plugins/observability.md) adds one metric to a plugin.
- **Next concept:** [Logs](logs.md) explains the stream that carries the events of the same run.
- **Reference:** [Observability Reference](../../reference/observability.md) lists every metric, label, grouping key and environment variable.
