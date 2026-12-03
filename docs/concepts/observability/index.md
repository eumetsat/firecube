# Observability

If you connect Firecube to monitoring, you learn which signals one command emits and which page explains each.

Firecube is a batch CLI, not a long-running service. One `firecube ingest` command emits signals while it runs and flushes what it can before the process exits.

Start with metrics, then logs, then traces:

- **Metrics** answer how much work happened and how the run performed.
- **Logs** explain what happened during the command.
- **Traces** show where time was spent across phases and batches.

<figure markdown="span">
  ![Firecube ingest emits Pushgateway-compatible metrics, structured logs, and OpenTelemetry traces.](../../assets/images/firecube-observability-signals.svg){ width="860" }
  <figcaption markdown="span">Firecube buffers metrics during the run and pushes them at the end when configured. Logs go to stderr while command output stays on stdout. Traces are exported through OpenTelemetry.</figcaption>
</figure>

## Batch Model

Firecube uses a batch-friendly model because one command is short-lived:

- Metrics are buffered during the command. Firecube pushes them to a Prometheus Pushgateway at the end when you configure one. [Metrics](metrics.md) explains why there is no scrape endpoint.
- Logs are written as the command runs.
- Traces are recorded while spans are active and flushed before exit.

The example runs one ingest of the test plugin `e2e_zarr` and keeps the two streams apart. The result goes to `result.json` and the logs go to `job.log`. The first line of `job.log` is one JSON object. Look at `trace_id` and `span_id`: they join the line to a trace.

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/lg1.zarr \
  --product-name e2e_zarr \
  --write-mode direct > result.json 2> job.log
echo "exit code: $?"
head -n 1 job.log
```

```text
exit code: 0
{"asctime":"2026-12-03T13:35:44Z","hostname":"worker-01","process":1123139,"thread":279191611369248,"name":"firecube.ingestor.e2e_zarr","filename":"resume_guard.py","lineno":150,"level":"INFO","trace_id":"addf1fba09c8a7daeaa3c62336ff2f49","span_id":"8c48dd19b49dd345","message":"resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=e2e_zarr"}
```

The control plane is separate from observability. Use ChunkManager operations when you need to inspect resume state, stuck runs, claims or cleanup records. [Control Plane (ChunkManager)](../control-plane.md) explains the records.

## Where To Start

Use [Metrics](metrics.md) when you need run counts, durations, storage errors or product-specific counters and gauges.

Use [Logs](logs.md) when you need command events, error messages, debug output or machine-readable stderr.

Use [Traces](traces.md) when you need timing across phases, batches, workers or external orchestrator jobs.

Operators who need to switch a signal on use [Enable Observability](../../operations/enable-observability.md).

Plugin authors emit product-specific metrics and spans through `ctx.telemetry`. See [Add Plugin Telemetry](../../guides/plugins/observability.md) for the plugin contract.

## Next Steps

- **Task:** [Enable Observability](../../operations/enable-observability.md) pushes metrics, exports traces, sets the log format and correlates a run.
- **Next concept:** [Metrics](metrics.md), [Logs](logs.md) and [Traces](traces.md) explain the three signals.
- **Reference:** [Observability Reference](../../reference/observability.md) lists every metric, environment variable, label and span.
