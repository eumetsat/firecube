# Traces

Operators learn here which spans an ingest emits, how they nest and how a trace matches an external job.

Firecube emits OpenTelemetry spans while an ingest runs. A span covers one phase of the run and records when it started and ended. The service name of the trace is `firecube-ingestor-<plugin>`.

## Span Destinations

If `OTEL_EXPORTER_OTLP_ENDPOINT` is set, Firecube exports the spans over OTLP HTTP. If only `OTEL_DEBUG=1` is set, Firecube prints each span as JSON to stdout. If both are set, the endpoint wins. With neither, the spans stay in the process and the log lines still carry their IDs.

## Span Tree

The span `firecube.cli.ingest` is the root of the trace. It holds `firecube.ingest`, which covers the plugin run. `firecube.ingest` holds one `firecube.batch` for each pipeline batch and one `firecube.finalize`. A staged write to S3 adds `firecube.upload_s3`.

The figure shows the nesting of the spans of one ingest.

<figure markdown="span">
  ![A tree of spans. The command span holds the run span. The run span holds one span for each batch and the finalize span.](../../assets/images/firecube-span-tree-light.svg#only-light){ width="860" }
  ![A tree of spans. The command span holds the run span. The run span holds one span for each batch and the finalize span.](../../assets/images/firecube-span-tree-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">The run span holds the batches and the finalization. Only [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] adds the two spans below each batch.</figcaption>
</figure>

[`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] adds `firecube.batch.prepare` and `firecube.batch.zarr_write` below each batch. [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] and [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] end the tree at the batch span. A plugin adds its own spans through [`ctx.telemetry`][firecube.plugin_sdk.PluginContext.telemetry].

Every batch runs on a worker thread, so Firecube carries the trace context into the worker threads. Each batch span stays below `firecube.ingest`.

The example sets `OTEL_DEBUG=1` and runs one ingest of the example plugin. The second command lists the span names. A span prints when it ends, so a child prints before its parent.

```bash
OTEL_DEBUG=1 firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/tr.zarr" \
  --product-name quickstart_plugin \
  --write-mode staged > spans.out 2> job.log
grep -E '^    "name": "firecube' spans.out
```

```text
    "name": "firecube.batch.prepare",
    "name": "firecube.batch.zarr_write",
    "name": "firecube.batch",
    "name": "firecube.finalize",
    "name": "firecube.ingest",
    "name": "firecube.cli.ingest",
```

[Trace Spans](../../reference/observability.md#trace-spans) lists every span with its attributes.

## Run Correlation

The span `firecube.ingest` carries the run ID of Firecube as `firecube.run_id`. The same ID names the run in `firecube chunks runs list`.

The environment variable `KFP_RUN_ID` carries the ID of an external job. If it is set, every span that Firecube opens below the root gets the attribute `kfp_run_id`. This includes `firecube.ingest`, `firecube.batch`, `firecube.finalize` and the spans of a plugin. Only the root span `firecube.cli.ingest` lacks it.

!!! note "Limits"
    - If a program installs its own OpenTelemetry `TracerProvider` before Firecube runs, Firecube leaves it as it is. That provider exports the Firecube spans. Only its own exporters apply.
    - Only a staged write to S3 emits the span `firecube.upload_s3`.

## What's Next

- **Task:** [Export Traces Over OTLP](../../operations/export-traces-over-otlp.md) sets the endpoint and checks the export.
- **Task:** [Carry A Run Identifier](../../operations/carry-a-run-identifier.md) ties a run to an external job.
- **Next concept:** [Logs](logs.md) explains how `trace_id` joins a log line to a trace.
- **Reference:** [Observability Reference](../../reference/observability.md) lists every span.
