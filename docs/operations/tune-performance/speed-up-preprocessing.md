# Speed Up Preprocessing

Operators use this task to speed up the processing of source files in an ingest run. After it, the run uses the batch size and the worker count that give the lowest duration.

## Before You Begin

- Measure the run first. Preprocessing dominates when `cpu_utilization_estimate` is near 1. See [Measure A Slow Run](measure-a-slow-run.md).
- Use the 300 files of `big_data`. The script is in [Measure A Slow Run](measure-a-slow-run.md#before-you-begin).
- Know what preprocessing covers. It is everything before the write step:
    - source discovery
    - parsing and decompression
    - transformation
    - the shaping of batches
- Change one setting at a time.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Record The Default Run

The default batch size is 10, and the default worker count is 1. The run has 30 batches.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/batch-default.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged 2>job.log | jq ".metrics.pipeline | {workers, batch_size, batches_total, duration_total_s, cpu_utilization_estimate}"
    ```

    ```text
    {
      "workers": 1,
      "batch_size": 10,
      "batches_total": 30,
      "duration_total_s": 2.8080251216888428,
      "cpu_utilization_estimate": 1.0
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "batch-default") }}

## Step 2: Raise The Batch Size

Set `pipeline_batch_size` to 30. The run has fewer batches. Compare `duration_total_s` with step 1.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/batch-larger.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_batch_size=30 2>job.log | jq ".metrics.pipeline | {workers, batch_size, batches_total, duration_total_s, cpu_utilization_estimate}"
    ```

    ```text
    {
      "workers": 1,
      "batch_size": 30,
      "batches_total": 10,
      "duration_total_s": 2.06304669380188,
      "cpu_utilization_estimate": 1.0
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "batch-larger") }}

A larger batch holds more data in memory. See [Reduce Memory Use](reduce-memory-use.md).

## Step 3: Raise The Worker Count

Set `pipeline_workers` to 4. The value 2 or more runs batches in parallel. Compare `duration_total_s` and `cpu_utilization_estimate` with step 2.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/workers-raised.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_workers=4 \
      --option pipeline_batch_size=30 2>job.log | jq ".metrics.pipeline | {workers, batch_size, batches_total, duration_total_s, cpu_utilization_estimate}"
    ```

    ```text
    {
      "workers": 4,
      "batch_size": 30,
      "batches_total": 10,
      "duration_total_s": 2.244086503982544,
      "cpu_utilization_estimate": 0.31558884229691825
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "workers-raised") }}

Keep the setting that gives the lowest `duration_total_s` on your own source window.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `pipeline_workers must be >= 1, got 0` (exit 70) | The value is below 1. | Set 1 or more. |
| `duration_total_s` rises when `workers` rises | The extra workers add no throughput for this plugin. | Return to the lower worker count. |
| The host runs out of CPU or disk speed | `extract_workers` and `pipeline_workers` multiply when both exceed 1. | Lower one of them. |
| A Parquet run writes many small files | Each batch writes one part file for each group. | Raise `pipeline_batch_size`. |
| The memory of the host grows | A larger batch or a higher worker count holds more data. | See [Reduce Memory Use](reduce-memory-use.md). |

## What's Next

- **Next task:** [Speed Up Zarr Writes](speed-up-zarr-writes.md) tunes the write step.
- **Next task:** [Reduce Memory Use](reduce-memory-use.md) lowers the memory of a run.
- **Concept:** [Write Domains](../../concepts/parallel-writes/write-domains.md) explains which writes run concurrently.
- **Reference:** [`EngineConfig`][firecube.plugin_sdk.EngineConfig] lists the defaults of every engine option.
