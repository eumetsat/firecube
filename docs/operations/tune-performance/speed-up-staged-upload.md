# Speed Up Staged Upload

Operators use this task to speed up the upload of a staged run to S3. After it, the run uploads with the number of workers that suits the network.

## Before You Begin

- Measure the run first. The upload dominates when `duration_upload_s` is a large part of `duration_total_s`. See [Measure A Slow Run](measure-a-slow-run.md).
- Use the 300 files of `big_data`. The script is in [Measure A Slow Run](measure-a-slow-run.md#before-you-begin).
- Export the four `FIRECUBE_*` variables of [Configure S3 Access](../s3-access.md). The Python example reads them from the environment.
- Create the bucket. The examples use the bucket `my-bucket`.
- Change one setting at a time.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

## Step 1: Measure The Upload With One Worker

A staged run uploads the finished workspace to the target after the pipeline ends. Set `upload_workers` to 1 for a baseline.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "s3://my-bucket/products/upload-1.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option upload_workers=1 2>job.log | jq ".metrics.pipeline | {duration_pipeline_s, duration_upload_s}"
    ```

    ```text
    {
      "duration_pipeline_s": 5.314367771148682,
      "duration_upload_s": 4.315426349639893
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "upload-1-worker") }}

## Step 2: Measure The Default Workers

The default is 4 upload workers. Compare `duration_upload_s` with step 1.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "s3://my-bucket/products/upload-4.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option upload_workers=4 2>job.log | jq ".metrics.pipeline | {duration_pipeline_s, duration_upload_s}"
    ```

    ```text
    {
      "duration_pipeline_s": 5.286774158477783,
      "duration_upload_s": 2.0990219116210938
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "upload-default") }}

## Step 3: Raise The Upload Workers

Set `upload_workers` to 16. Compare `duration_upload_s` with step 2.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "s3://my-bucket/products/upload-16.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option upload_workers=16 2>job.log | jq ".metrics.pipeline | {duration_pipeline_s, duration_upload_s}"
    ```

    ```text
    {
      "duration_pipeline_s": 5.193154573440552,
      "duration_upload_s": 2.047578811645508
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "upload-16-workers") }}

Keep the lowest value after which `duration_upload_s` stops falling on your own network.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `duration_upload_s` does not fall | The network, the throttling of the store, the object count or the speed of the workspace limits the upload. | Check each of them. To lower the object count, see [Speed Up Zarr Writes](speed-up-zarr-writes.md). |
| `duration_upload_s` is `0.0` | The target is local, so no upload ran. | Run against an S3 target. |
| `upload_workers must be at least 1.` (exit 2) | The value is below 1. | Set 1 or more. |
| `Unable to locate credentials` | The `FIRECUBE_*` variables are missing. | See [Configure S3 Access](../s3-access.md). |

## What's Next

- **Next task:** [Reduce Memory Use](reduce-memory-use.md) lowers the peak memory of a run.
- **Task:** [Control Workspace Cleanup](../control-workspace-cleanup.md) sets the workspace that the upload reads.
- **Concept:** [Product Storage](../../concepts/storage.md#the-write-mode) explains the write modes.
- **Reference:** [Storage Drivers](../../reference/storage-drivers.md) compares the S3 drivers.
