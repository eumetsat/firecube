# Traces

If you inspect slow phases or batches, you learn which spans a command emits and how to find its run.

Firecube emits OpenTelemetry spans while a command runs. Use traces to inspect slow phases,
understand batch timing, or connect a Firecube run to an external job.

To export spans, see
[Export Traces](../../operations/enable-observability.md#export-traces).

## Span Hierarchy

An ingest trace starts at the CLI command `firecube.cli.ingest`. Below it, the
`firecube.ingest` span covers the plugin run. A `firecube.batch` span covers
each pipeline batch. A `firecube.finalize` span covers finalization. A
`firecube.upload_s3` span covers the staged upload when S3 staged writes are
used. Source discovery has no span of its own.

The example sets `OTEL_DEBUG=1` and runs one ingest of the test plugin `e2e_zarr`. Firecube then writes each span to stdout as a JSON object. The result of the command uses the same stream. A span prints when it ends, so a child span prints before its parent. The first command prints the first 10 lines of stdout. The second command lists the span names.

```bash
OTEL_DEBUG=1 firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/tr1.zarr \
  --product-name e2e_zarr \
  --write-mode direct > spans.out 2> job.log
echo "exit code: $?"
head -n 10 spans.out
grep -E '^    "name": "firecube' spans.out
```

The first span is `firecube.batch.prepare`. It has a `parent_id`. The span `firecube.cli.ingest` prints last, because it is the root of the trace.

```text
exit code: 0
{
    "name": "firecube.batch.prepare",
    "context": {
        "trace_id": "0xf4f080e883891aefdfbe6bc0af96cacb",
        "span_id": "0x5f88c6c407709b19",
        "trace_state": "[]"
    },
    "kind": "SpanKind.INTERNAL",
    "parent_id": "0x7cb6daadfc6a7e85",
    "start_time": "2026-12-03T13:36:41.218300Z",
    "name": "firecube.batch.prepare",
    "name": "firecube.batch.zarr_write",
    "name": "firecube.batch",
    "name": "firecube.finalize",
    "name": "firecube.ingest",
    "name": "firecube.cli.ingest",
```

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

- **Task:** [Enable Observability](../../operations/enable-observability.md) exports traces and correlates a run.
- **Task:** [Add Plugin Telemetry](../../guides/plugins/observability.md) adds a plugin span.
- **Next concept:** [Logs](logs.md) explains how `trace_id` joins a log line to a trace.
- **Next concept:** [Metrics](metrics.md) explains the end-of-run metrics.
- **Reference:** [Observability Reference](../../reference/observability.md) lists every span.
