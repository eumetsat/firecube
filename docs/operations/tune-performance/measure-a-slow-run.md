# Measure A Slow Run

Operators use this task to find the phase that dominates a slow ingest run. After it, you know which tuning task to run next.

## Before You Begin

- Choose a representative source window, such as one day of files.
- Use a new target for each measured run. A target that holds an earlier run blocks the next run.
- Change one setting between two measured runs. Otherwise the numbers do not show which change helped.

The tuning tasks use `big_data`, a window of 300 files in the format of the example plugin. The directory holds 279 MB. This script writes it. It is not a Firecube command.

```bash
python - <<'PY'
from pathlib import Path

import numpy as np
import xarray as xr

out = Path("big_data")
out.mkdir(exist_ok=True)
rng = np.random.default_rng(0)
start = np.datetime64("2024-07-01T00:00:00", "ns")
for i in range(300):
    ds = xr.Dataset(
        {
            name: (("timestamp", "latitude", "longitude"), rng.normal(size=(1, 200, 300)))
            for name in ("temperature_c", "humidity_pct")
        },
        coords={
            "timestamp": [start + np.timedelta64(i, "h")],
            "latitude": np.linspace(30, 60, 200),
            "longitude": np.linspace(-10, 30, 300),
        },
        attrs={"title": "Synthetic source"},
    )
    ds.to_netcdf(out / f"sample{i + 1:04d}.nc")
PY
```

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way.

<figure markdown="span">
  ![A run reads source files, preprocesses them and writes the output. In staged mode it then uploads the output. The run summary measures each phase.](../../assets/images/firecube-performance-bottlenecks-light.svg#only-light){ width="860" }
  ![A run reads source files, preprocesses them and writes the output. In staged mode it then uploads the output. The run summary measures each phase.](../../assets/images/firecube-performance-bottlenecks-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Tune the phase that dominates the run. The run summary shows which phase that is.</figcaption>
</figure>

## Step 1: Run A Bounded Window

The summary of an ingest run holds its timings under `metrics.pipeline`. The example saves the summary in `summary.json` and prints the values that name the phases.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/big_data" \
      --target "file://${PWD}/out/cube.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged 2>job.log | tee summary.json | jq ".metrics.pipeline | {files_processed, duration_total_s, duration_pipeline_s, duration_upload_s, non_cpu_wait_s, storage_client_errors, batches_failed}"
    ```

    ```text
    {
      "files_processed": 300,
      "duration_total_s": 3.059736490249634,
      "duration_pipeline_s": 3.059736490249634,
      "duration_upload_s": 0.0,
      "non_cpu_wait_s": 0.0,
      "storage_client_errors": 0,
      "batches_failed": 0
    }
    ```

=== "Python"

    {{ python_example("Product.ingest", "measure") }}

Record these values beside the timings:

- the number and total size of the source files
- the output format and the write mode
- the storage type and the driver of the target
- `pipeline_batch_size`, `pipeline_workers` and `upload_workers`
- the Zarr sharding and compression settings

## Step 2: Read The Phases

Print the values that split the pipeline duration:

```bash
jq ".metrics.pipeline | {bytes_ingested, duration_batch_creation_s, duration_processing_s, duration_cpu_s, cpu_utilization_estimate}" summary.json
```

```text
{
  "bytes_ingested": 291804900,
  "duration_batch_creation_s": 0.002661466598510742,
  "duration_processing_s": 3.057055711746216,
  "duration_cpu_s": 3.25147608,
  "cpu_utilization_estimate": 1.0
}
```

Match the reading to a task:

| Reading | Meaning | Task |
|---|---|---|
| `cpu_utilization_estimate` near 1 | The run uses the CPU all the time while it processes source files. | [Speed Up Preprocessing](speed-up-preprocessing.md) |
| `non_cpu_wait_s` high | The run waits for storage or another resource. | [Speed Up Zarr Writes](speed-up-zarr-writes.md) |
| `duration_upload_s` a large part of `duration_total_s` | The staged upload dominates. | [Speed Up Staged Upload](speed-up-staged-upload.md) |
| The host runs out of memory | Memory needs its own measurement. | [Reduce Memory Use](reduce-memory-use.md) |

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Existing entries for product` | The target holds an earlier run. | Use a new target for each measured run, such as `out/cube-2.zarr`. |
| `batches_failed` or `storage_client_errors` above 0 | Batches or storage calls failed. | Fix the failure before you tune. See [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md). |
| `duration_upload_s` is `0.0` | The target is local, so no upload ran. | Measure the upload on an S3 target. |
| `firecube zarr validate` takes too long | The store has many chunks. | Give the command a chunk budget or a time budget. See [Bound The Cost](../zarr/validate.md#step-2-bound-the-cost). |

## What's Next

- **Next task:** [Speed Up Preprocessing](speed-up-preprocessing.md) sets the batch size and the pipeline workers.
- **Next task:** [Speed Up Zarr Writes](speed-up-zarr-writes.md) aligns the batches with the chunks.
- **Next task:** [Speed Up Staged Upload](speed-up-staged-upload.md) sets the upload workers.
- **Next task:** [Reduce Memory Use](reduce-memory-use.md) lowers the peak memory.
- **Reference:** [Benchmarks](../../reference/benchmarks.md) lists measured workloads for comparison.
