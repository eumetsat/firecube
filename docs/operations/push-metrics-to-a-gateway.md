# Push Metrics To A Gateway

Operators of a batch job use this task to push the metrics of each run to a Pushgateway. After it, Prometheus scrapes the metrics of the job from the gateway.

## Before You Begin

- Run a Pushgateway that the job can reach. The examples use `http://localhost:9091`.
- Know that Firecube pushes one snapshot when the run ends.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Set The Gateway URL

Export the URL in the environment of the job:

```bash
export FIRECUBE_PUSHGATEWAY_URL="http://localhost:9091"
```

Alternatively, set the URL in `~/.config/firecube/config.toml`. If both are set, the environment variable wins.

```toml
[metrics]
pushgateway_url = "http://localhost:9091"
```

## Step 2: Run The Ingest

Run the command as usual. Firecube pushes the metrics of the run at its end.

=== "CLI"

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

    {{ python_example("Product.ingest", "push-metrics") }}

## Step 3: Check The Gateway

List the metric names of the run at the gateway. The names carry the prefix `firecube_`.

```bash
curl -s http://localhost:9091/metrics | grep -o "^firecube_pipeline_[a-z_]*" | sort -u | head -n 5
```

```text
firecube_pipeline_batch_creation_duration_seconds
firecube_pipeline_batch_duration_seconds
firecube_pipeline_batches_created
firecube_pipeline_batches_failed_created
firecube_pipeline_batches_failed_total
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The gateway holds no `firecube_` metric | You set no URL, or `FIRECUBE_METRICS_DISABLED` is `true`. | Export the URL. Unset the variable. |
| The log has `Failed to push metrics to Pushgateway` | The gateway refused the push or was unreachable. The result of the run does not change. | Read the `error` field of the log line. Check the URL. |
| A killed run has no metrics | The push happens when the run ends, and `SIGKILL` skips it. | Run again. |
| The gateway shows the metrics of the latest run only | Runs with the same grouping key share a group. | Add `run_id` to the grouping keys. See [Carry A Run Identifier](carry-a-run-identifier.md). |

## What's Next

- **Next task:** [Carry A Run Identifier](carry-a-run-identifier.md) keeps the metrics of each run apart.
- **Next task:** [Export Traces Over OTLP](export-traces-over-otlp.md) sends the spans of the run to a collector.
- **Concept:** [Metrics](../concepts/observability/metrics.md) explains the push and the owner of each metric.
- **Reference:** [Observability Reference](../reference/observability.md) lists every metric, label and environment variable.
