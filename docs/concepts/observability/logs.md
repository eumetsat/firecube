# Logs

If you collect logs, you learn where Firecube writes them and how a log line joins a trace.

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

The example runs the same ingest of the test plugin `e2e_zarr` twice. The first run uses the default JSON format. The second run sets `FIRECUBE_LOG_FORMAT=plain`. The commands print the first two lines of the log of each run. Compare the fields of the two formats. The plain lines show the time, the level, the logger and the message. The JSON lines also carry `trace_id` and `span_id`.

```bash
firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/lg1.zarr \
  --product-name e2e_zarr \
  --write-mode direct > result.json 2> job.log
echo "exit code: $?"
head -n 2 job.log

FIRECUBE_LOG_FORMAT=plain firecube ingest e2e_zarr \
  --input-data file:///data/products/src \
  --target file:///data/products/lg2.zarr \
  --product-name e2e_zarr \
  --write-mode direct > result.json 2> job.log
echo "exit code: $?"
head -n 2 job.log
```

```text
exit code: 0
{"asctime":"2026-12-03T13:35:44Z","hostname":"worker-01","process":1123139,"thread":279191611369248,"name":"firecube.ingestor.e2e_zarr","filename":"resume_guard.py","lineno":150,"level":"INFO","trace_id":"addf1fba09c8a7daeaa3c62336ff2f49","span_id":"8c48dd19b49dd345","message":"resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=e2e_zarr"}
{"asctime":"2026-12-03T13:35:44Z","hostname":"worker-01","process":1123139,"thread":279191611369248,"name":"firecube.ingestor.e2e_zarr","filename":"base.py","lineno":636,"level":"INFO","trace_id":"addf1fba09c8a7daeaa3c62336ff2f49","span_id":"8c48dd19b49dd345","message":"Found 3 files"}
exit code: 0
[14:35:45] [INFO] [firecube.ingestor.e2e_zarr:150] resume-guard: duration=0.0003s runs_enumerated=0 spans_scanned=0 product=e2e_zarr
[14:35:45] [INFO] [firecube.ingestor.e2e_zarr:636] Found 3 files
```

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

- **Task:** [Enable Observability](../../operations/enable-observability.md) sets the log format and level.
- **Task:** [Add Plugin Telemetry](../../guides/plugins/observability.md) states the logging rules for plugin code.
- **Next concept:** [Traces](traces.md) explains the spans that `trace_id` and `span_id` point to.
- **Reference:** [Observability Reference](../../reference/observability.md) lists the log fields.
