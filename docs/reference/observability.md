# Observability Reference

This reference lists Firecube's metrics, logs, traces, and Pushgateway
configuration surface.

For the operational model, see [Observability](../concepts/observability/index.md).
For plugin telemetry rules, see
[Add Plugin Telemetry](../guides/plugins/observability.md).

## Metric Kinds

| Kind | Meaning | Name normalization |
|---|---|---|
| `counter` | Value increments a running counter | Adds `_total` when missing |
| `gauge` | Value sets the current measurement | No suffix added |

Firecube sanitizes metric names for Prometheus. It adds the `firecube_` prefix
when the prefix is missing. A counter that a plugin emits as `scenes_parsed`
becomes `firecube_scenes_parsed_total`.

## Labels

Every pushed metric includes these base labels:

| Label | Meaning |
|---|---|
| `plugin` | Plugin name |
| `product` | Product name |
| `output_format` | Output format such as `zarr` or `parquet` |
| `write_mode` | `direct` or `staged` for ingest metrics, `rebuild` for index rebuild metrics |

Default optional metadata labels:

```text
group, forecast_horizon_hours, msg_region, satellite, status, error_type, resolution
```

Extend the label allowlist with either config or environment:

```toml
[metrics]
label_allowlist = ["frp_variant", "custom_label"]
```

```bash
export FIRECUBE_METRICS_LABEL_ALLOWLIST="frp_variant,custom_label"
```

Firecube drops a metadata key that is not in the allowlist. A metadata key in
the allowlist becomes a label. This includes a key named `run_id`.

Firecube also injects the run identifier as the `run_id` label. This happens
when `FIRECUBE_METRICS_INCLUDE_RUN_ID_LABEL` has the value `1`, `true`, `yes`
or `on`. The comparison ignores case. Any other value, or no value, does not
inject the run identifier.

Firecube truncates a string label value to 128 characters. It replaces a
dictionary, a list of more than 5 items, or an item longer than 64 characters
with an empty value.

For the rules on label values, see
[Add Plugin Telemetry](../guides/plugins/observability.md).

## Log Fields

Firecube writes one JSON object for each log line when `FIRECUBE_LOG_FORMAT` is
`json`. The variable `FIRECUBE_LOG_STRUCTURED_FIELDS` selects the fields. It
takes a comma-separated list and its default is the list below.

| Field | Meaning |
|---|---|
| `asctime` | Timestamp of the log line in UTC, format `YYYY-MM-DDTHH:MM:SSZ` |
| `hostname` | Host that wrote the line |
| `process` | Process ID |
| `thread` | Thread ID |
| `name` | Logger name |
| `filename` | Source file that logged |
| `lineno` | Line number in that file |
| `level` | Log level |
| `trace_id` | Trace ID of the active span, or an empty string |
| `span_id` | Span ID of the active span, or an empty string |
| `message` | Log message |

A field that is not one of these names takes its value from the log record.
The value is `null` when the record has no such attribute. The `plain` format ignores the
field list and carries no trace fields. Firecube adds `exc_info` when the line
records an exception.

## Environment Variables

{{ render_env_vars() }}

## Trace Spans

Common ingest spans:

| Span | Key attributes | When emitted |
|---|---|---|
| `firecube.cli.ingest` | `firecube.plugin`, `firecube.write_mode` | Ingest CLI command |
| `firecube.ingest` | `firecube.run_id`, `firecube.plugin`, `firecube.product` | Full plugin run |
| `firecube.batch` | `firecube.batch_id` | Each pipeline batch |
| `firecube.finalize` | none | Run finalization |
| `firecube.upload_s3` | `firecube.target` | Staged upload to S3 |

Template-specific spans:

| Template path | Additional spans |
|---|---|
| `GenericZarrIngestor` | `firecube.batch.prepare`, `firecube.batch.zarr_write` |
| Tensogram output | `firecube.batch.prepare`, `firecube.batch.tensogram_write` |
| `GenericParquetIngestor` | Uses the common batch span unless the plugin emits its own spans |
| `DirectZarrIngestor` | Uses the common batch span unless the plugin emits its own spans |

## Config File

Firecube reads metric settings from the `[metrics]` table of
`~/.config/firecube/config.toml`.

| Key | Meaning |
|---|---|
| `pushgateway_url` | Pushgateway URL. The environment variable `FIRECUBE_PUSHGATEWAY_URL` overrides it. |
| `label_allowlist` | List of metadata keys that become labels. Defaults, config values, and environment values are merged. |

The [Configuration Reference](config.md) shows the file in full. To switch the
push on, see
[Enable Observability](../operations/enable-observability.md#send-metrics-to-a-pushgateway).

## Pushgateway Grouping

By default, Firecube groups pushed metrics by:

```text
instance,plugin,product
```

The grouping partitions the pushed metrics by the values of the selected keys.
Two runs with the same values share one group. For per-run separation, add the
key `run_id` or another key whose value is unique for each run. The key
`run_id` takes the run identifier. A key other than `instance`, `plugin`,
`product` or `run_id` reads its value from `FIRECUBE_PUSHGATEWAY_GROUP_<KEY>`.
The example below does not separate runs, because every run reads the same
`workflow` value:

```bash
export FIRECUBE_PUSHGATEWAY_GROUPING_KEYS="instance,plugin,product,workflow"
export FIRECUBE_PUSHGATEWAY_GROUP_WORKFLOW="nightly-fire"
```

## Standard Run Metrics

These metrics are emitted from the run summary.

{{ render_metrics_table() }}

The telemetry sink may also emit best-effort process memory gauges such as
`firecube_process_memory_peak_rss_bytes`.

DirectZarr startup and `firecube zarr index rebuild` emit the counter
`firecube_index_ensured_total` once for each resolved index.

## Storage Metrics In The Manifest

The ingest JSON manifest includes an engine-owned `metrics.storage` object when
storage information is available.

| Field | Meaning |
|---|---|
| `control_root` | Product-local `.firecube/` directory URI used by ChunkManager |
| `latest_pointer` | Product-local `.firecube/checkpoint/_hint.json` checkpoint hint URI |
| `path` | Final output path |
| `bytes` | Bytes written |
| `files` | Files written |
| `duration_s` | Storage write or upload duration |
| `storage_type` | Storage class such as `local` or `s3` |

Plugins should not construct this object manually.

## Next Steps

- **[Observability](../concepts/observability/index.md)** — metrics, logs, and traces model
- **[Metrics](../concepts/observability/metrics.md)** — metric usage and plugin emission
- **[Add Plugin Telemetry](../guides/plugins/observability.md)** — plugin telemetry rules
