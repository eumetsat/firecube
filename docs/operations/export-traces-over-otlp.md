# Export Traces Over OTLP

Operators of a batch job use this task to export the spans of each ingest to an OTLP collector. After it, the collector receives one trace for each run.

## Before You Begin

- Run a collector with an OTLP HTTP receiver. The examples use `http://localhost:4318/v1/traces`.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Set The Endpoint

Export the endpoint of the collector:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4318/v1/traces"
```

If the collector needs headers, export them as well:

```bash
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <token>"
```

To print the spans without a collector, set `OTEL_DEBUG=true` instead. Firecube then writes each span to stdout. If an endpoint is also set, the endpoint wins.

## Step 2: Run The Ingest

Run the ingest as usual. A script that calls [`open_product`][firecube.open_product] reads no `OTEL_*` variable. The script installs its own `TracerProvider` before the call, and Firecube sends its spans to it.

=== "CLI"

    The example writes the log lines to `job.log`.

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged 2>job.log | jq -r .stored_at
    ```

    ```text
    file:///tmp/firecube-docs/out/cube.zarr
    ```

=== "Python"

    {{ python_example("Product.ingest", "host-traces") }}

## Step 3: Find The Trace

Firecube logs the endpoint when the run begins:

```bash
grep -m 1 -o "Tracing configured[^\"]*" job.log
```

```text
Tracing configured (OTLP endpoint=http://localhost:4318/v1/traces)
```

Read the trace ID from a log line of the run, then search it in the tracing backend. The service name of the trace is `firecube-ingestor-quickstart_plugin`.

```bash
grep -m 1 -o "\"trace_id\":\"[0-9a-f]\{32\}\"" job.log
```

```text
"trace_id":"afeca5d6767e6bc7b23ad02f25a228c5"
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The log has no `Tracing configured` line | The shell of the command has no `OTEL_EXPORTER_OTLP_ENDPOINT`. | Export the endpoint. |
| The log has `Tracing in DEBUG console mode (no OTLP endpoint)` | You set `OTEL_DEBUG` and no endpoint. | Export the endpoint. |
| The spans reach the host exporter only | The program installed its own `TracerProvider` before Firecube. | Configure the exporter on that provider. |

## What's Next

- **Next task:** [Carry A Run Identifier](carry-a-run-identifier.md) ties a trace to an external job.
- **Next task:** [Choose A Log Format](choose-a-log-format.md) keeps the trace fields in the log lines.
- **Concept:** [Traces](../concepts/observability/traces.md) explains the span tree of a run.
- **Reference:** [Observability Reference](../reference/observability.md#trace-spans) lists every span with its attributes.
