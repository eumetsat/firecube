# Traces

Operators who inspect slow phases or batch timing read this page to learn which spans a Firecube command emits. It also shows how a trace joins to an external job. After it, you can read a Firecube trace and find the run in your tracing backend.

Firecube emits OpenTelemetry spans while a command runs. Use traces to inspect slow phases,
understand batch timing, or connect a Firecube run to an external job.

To export spans, see
[Export Traces](../../operations/enable-observability.md#export-traces).

## What Traces Show

An ingest trace starts at the CLI command `firecube.cli.ingest`. Below it, the
`firecube.ingest` span covers the plugin run. A `firecube.batch` span covers
each pipeline batch. A `firecube.finalize` span covers finalization. A
`firecube.upload_s3` span covers the staged upload when S3 staged writes are
used. Source discovery has no span of its own.

Template spans add detail where the engine owns the work. For example,
`GenericZarrIngestor` emits preparation and Zarr write spans around each batch.
Plugins can add product-specific spans for work the engine cannot describe. The
[Observability Reference](../../reference/observability.md#trace-spans) lists
every span.

When `pipeline_workers` is 2 or more, Firecube preserves trace parentage across worker
threads. Batch spans still appear under the run trace instead of becoming
disconnected root spans.

## Plugin Spans

Use `ctx.telemetry.span(...)` for product-specific phases. See
[Add Plugin Telemetry](../../guides/plugins/observability.md) for the full span
contract and usage guidance.

## Run Correlation

A trace joins to an external job through the run identifier. The span
`firecube.ingest` carries the identifier of the Firecube run as `firecube.run_id`.

The environment variable `KFP_RUN_ID` carries the identifier of the external job. When it is set, every span that the telemetry sink opens gets the attribute `kfp_run_id`. This covers `firecube.ingest`, `firecube.batch`, `firecube.finalize` and plugin spans. The CLI span `firecube.cli.ingest` does not get it. To set the variable, see
[Correlate A Run](../../operations/enable-observability.md#correlate-a-run).

## Next Steps

- **[Enable Observability](../../operations/enable-observability.md)** — export traces and correlate a run
- **[Metrics](metrics.md)** — end-of-run metrics
- **[Logs](logs.md)** — structured logs and stdout/stderr behavior
- **[Observability Reference](../../reference/observability.md)** — complete observability surface
