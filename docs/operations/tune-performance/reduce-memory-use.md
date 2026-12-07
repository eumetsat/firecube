# Reduce Memory Use

Operators use this task to lower the peak memory of an ingest run. After it, the run fits the memory of the host.

## Before You Begin

- Run on Linux. The CLI example uses GNU `time`.
- Use the 300 files of `big_data`. The script is in [Measure A Slow Run](measure-a-slow-run.md#before-you-begin).
- Use a new target for each measured run.
- Change one setting at a time. Do not tune memory by guessing.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Measure The Peak Memory

Run the ingest under `time` and read the peak resident set size. The example uses 4 workers and a batch size of 100. The Python example reads the peak of its own process.

=== "CLI"

    ```bash
    /usr/bin/time -v firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/memory-base.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_workers=4 \
      --option pipeline_batch_size=100 2>&1 >/dev/null | grep "Maximum resident"
    ```

    ```text
    	Maximum resident set size (kbytes): 678016
    ```

=== "Python"

    {{ python_example("Product.ingest", "peak-memory") }}

## Step 2: Lower The Batch Size

Set `pipeline_batch_size` to 10. Each batch holds its source data in memory.

=== "CLI"

    ```bash
    /usr/bin/time -v firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/memory-batch.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_workers=4 \
      --option pipeline_batch_size=10 2>&1 >/dev/null | grep "Maximum resident"
    ```

    ```text
    	Maximum resident set size (kbytes): 311756
    ```

=== "Python"

    {{ python_example("Product.ingest", "peak-memory-batch") }}

## Step 3: Lower The Worker Count

Set `pipeline_workers` to 1. Compare the peak with step 2.

=== "CLI"

    ```bash
    /usr/bin/time -v firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/memory-workers.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option pipeline_workers=1 \
      --option pipeline_batch_size=10 2>&1 >/dev/null | grep "Maximum resident"
    ```

    ```text
    	Maximum resident set size (kbytes): 267608
    ```

=== "Python"

    {{ python_example("Product.ingest", "peak-memory-workers") }}

If the run uses staged mode, set `workspace` to a directory with enough disk. See [Control Workspace Cleanup](../control-workspace-cleanup.md).

If you set `zarr_unit_write_buffer`, expect more memory in each process. See [The Unit Write Buffer](../../concepts/output-formats/zarr/unit-write-buffer.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The run is slower after the change | Smaller batches mean more batches, and each batch has a fixed cost. | Compare `duration_total_s`. See [Speed Up Preprocessing](speed-up-preprocessing.md). |
| `pipeline_batch_size must be >= 1, got 0` (exit 70) | The value is below 1. | Set 1 or more. |

## What's Next

- **Next task:** [Speed Up Preprocessing](speed-up-preprocessing.md) compares the duration of each batch size.
- **Next task:** [Measure A Slow Run](measure-a-slow-run.md) reads the phases of a run.
- **Reference:** [Unit Write Buffer, Sharded S3](../../reference/benchmarks.md#unit-write-buffer-sharded-s3) lists the memory of a process that uses the buffer.
