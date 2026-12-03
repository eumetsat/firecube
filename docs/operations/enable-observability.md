# Enable Observability

This page is for the operator of a Firecube batch job. After it, the job pushes metrics to a Pushgateway and exports traces over OTLP. It also writes the log format you choose and carries one run identifier across all three.

Each section is independent. Do the sections you need. For the reasons behind the batch model, see [Observability](../concepts/observability/index.md).

## Send Metrics To A Pushgateway

Firecube has no `/metrics` endpoint. It pushes one snapshot when the command ends.

1. Set the Pushgateway URL in the environment:

   ```bash
   export FIRECUBE_PUSHGATEWAY_URL="http://localhost:9091"
   ```

2. Alternatively, set it in `~/.config/firecube/config.toml`:

   ```toml
   [metrics]
   pushgateway_url = "http://localhost:9091"
   ```

3. Run the command and open the Pushgateway page. Its metrics carry the prefix `firecube_`.

If both are set, the environment variable wins. If neither is set, the command runs and pushes nothing.

To stop pushing in one environment, set `FIRECUBE_METRICS_DISABLED=true`.

## Export Traces

Firecube exports spans only when an OTLP HTTP endpoint is set. The service name of an ingest trace is `firecube-ingestor-<plugin>`.

1. Set the endpoint of the collector:

   ```bash
   export OTEL_EXPORTER_OTLP_ENDPOINT="http://otel-collector:4318/v1/traces"
   ```

2. If the collector needs headers, set them:

   ```bash
   export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <token>"
   ```

3. Run the command. Firecube logs `Tracing configured (OTLP endpoint=...)` at the start.

To print spans without a collector, set `OTEL_DEBUG=true`. Firecube then writes each span to stdout. If an endpoint is also set, the endpoint wins.

## Set The Log Format

Firecube writes logs to stderr and command output to stdout. The default format is JSON. See [Formats](../concepts/observability/logs.md#formats) for the difference.

1. Choose the format:

   ```bash
   export FIRECUBE_LOG_FORMAT=plain
   ```

2. Optionally, set the level:

   ```bash
   export FIRECUBE_LOG_LEVEL=DEBUG
   ```

The JSON fields are listed in [Log Fields](../reference/observability.md#log-fields). The plain format has no `trace_id` field. Keep the JSON format to join logs with traces.

Use `FIRECUBE_DEBUG=1` to enable DEBUG logs for Firecube only. It also prints the traceback of an unexpected error.

To silence the coarse progress lines, add `--option no_progress=true` to the ingest command. Parallel Zarr evidence lines still print. See [Progress Logs](../concepts/observability/logs.md#progress-logs).

## Correlate A Run

Firecube assigns the run ID. The command refuses `--option run_id` with exit 2. To tie a run to an external job, set `KFP_RUN_ID`.

1. Set `KFP_RUN_ID` to the identifier of the external job before the ingest command:

   ```bash
   export KFP_RUN_ID="<external-job-id>"
   ```

2. Run the ingest command as usual. The telemetry sink adds the identifier as the span attribute `kfp_run_id` to every span that it opens. The span `firecube.ingest` also carries the run ID as `firecube.run_id`. See [Run Correlation](../concepts/observability/traces.md#run-correlation).

3. To keep the metrics of each run apart, add `run_id` to the grouping keys. The key takes the run ID that Firecube assigned:

   ```bash
   export FIRECUBE_PUSHGATEWAY_GROUPING_KEYS="instance,plugin,product,run_id"
   ```

`KFP_RUN_ID` reaches the spans only. The control plane and the metrics do not record it. To find the run of an external job, search your tracing backend for `kfp_run_id`. Read `firecube.run_id` from the trace. Then list the runs of the product:

```bash
firecube chunks runs list --target s3://bucket/products/MY_PRODUCT.zarr
```

If the command has a slot window, Firecube appends `__slot=<start>-<end>` to the run ID.

## Next Steps

- **Reference:** [Observability Reference](../reference/observability.md). Environment variables, labels, spans and log fields.
- **Concept:** [Retries And Recovery](../concepts/orchestration/retries.md). What a retry keeps and replaces, and why each retry gets a new run identifier.
