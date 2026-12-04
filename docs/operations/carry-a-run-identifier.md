# Carry A Run Identifier

Operators of an external scheduler use this task to tie an ingest run to an external job. After it, you can find the run of a job from the identifier of the job.

## Before You Begin

- Export the spans or print them. `KFP_RUN_ID` reaches the spans only. See [Export Traces Over OTLP](export-traces-over-otlp.md).
- Do not pass `--option run_id`. Firecube assigns the run ID.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Set The Job Identifier

Export the identifier of the external job before the ingest command. Replace the example value.

```bash
export KFP_RUN_ID="nightly-0042"
```

## Step 2: Run The Ingest

The example prints the spans to `spans.out` with `OTEL_DEBUG=1`.

```bash
OTEL_DEBUG=1 firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/cube.zarr" \
  --product-name quickstart_plugin \
  --write-mode staged 2>job.log >spans.out; echo "exit code: $?"
```

```text
exit code: 0
```

## Step 3: Find The Job In The Spans

Every span below the root span `firecube.cli.ingest` carries the attribute `kfp_run_id`.

```bash
grep "kfp_run_id" spans.out | sort | uniq -c
```

```text
      5         "kfp_run_id": "nightly-0042"
```

## Step 4: Read The Run ID

The span `firecube.ingest` carries the run ID of Firecube as `firecube.run_id`. The same ID names the run in the control plane. A run with a slot window appends `__slot=<start>-<end>` to the ID.

A script that calls [`open_product`][firecube.open_product] also reads `KFP_RUN_ID`. The script sets it in its own environment and collects the spans with the exporter of its own `TracerProvider`.

=== "CLI"

    ```bash
    grep "firecube.run_id" spans.out | sort -u
    ```

    ```text
            "firecube.run_id": "quickstart_plugin-host-4ffc6a3af6274c87a8ea509b003c5854",
    ```

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-4ffc6a3af6274c87a8ea509b003c5854 complete   active   2     3     
    ```

=== "Python"

    {{ python_example("Product.ingest", "run-identifier") }}

## Step 5: Keep The Metrics Of Each Run Apart

The metrics do not carry `KFP_RUN_ID`. Add the run ID to the grouping keys of the Pushgateway:

```bash
export FIRECUBE_PUSHGATEWAY_GROUPING_KEYS="instance,plugin,product,run_id"
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Unknown option 'run_id' for plugin` (exit 2) | Firecube assigns the run ID, so it refuses the option. | Remove the option. Export `KFP_RUN_ID` instead. |
| `spans.out` has no `kfp_run_id` | The shell of the command has no `KFP_RUN_ID`. | Export it before the command. |
| `firecube.run_id` is not in `spans.out` | Firecube printed or exported no span. | Set `OTEL_DEBUG=1`, or see [Export Traces Over OTLP](export-traces-over-otlp.md). |

## What's Next

- **Next task:** [Push Metrics To A Gateway](push-metrics-to-a-gateway.md) pushes the metrics that the grouping key separates.
- **Concept:** [Run Correlation](../concepts/observability/traces.md#run-correlation) explains where `kfp_run_id` appears.
- **Concept:** [Retries](../concepts/orchestration/retries.md) explains why each retry gets a new run ID.
- **Reference:** [Observability Reference](../reference/observability.md) lists every environment variable.
