# Derive Slot Ranges From A Scheduler Index

Operators of an indexed scheduler use this task to start identical workers that each derive their own range. After it, the task index of each worker selects its range.

## Before You Begin

- Preallocate the product. See [Preallocate A Product](preallocate.md).
- Use a scheduler that sets the environment variable `JOB_COMPLETION_INDEX` for each task, such as a Kubernetes Indexed Job.
- Choose a slot size that covers whole stored units. See [Plan Slot Ranges](plan-slot-ranges.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The product `out/sched.zarr` is preallocated. Use your own plugin instead of `my_plugin`, one that declares `index_spec()` with a time axis. The output comes from an example run. On S3, substitute your target URI. The Python call has no environment lookup. A script reads the task index itself and passes `slot_window` to [`Product.ingest`][firecube.Product.ingest], as in [Start And Verify Workers](start-workers.md).

## Step 1: Start A Worker With A Task Index

Set the task index and the slot size. The worker with index `N` owns the range from `N` times the slot size up to the next multiple.

=== "CLI"

    ```bash
    export JOB_COMPLETION_INDEX="1"
    export FIRECUBE_SLOT_SIZE="100"

    firecube ingest my_plugin \
      --target "file://${PWD}/out/sched.zarr" \
      --write-mode direct \
      --slot-group data 2>/dev/null | jq -c "{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}"
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "scheduler-index") }}

Index 0 owns `[0, 100)`. Index 1 owns `[100, 200)`, and so on.

## Step 2: Verify The Derived Range

Plan the ranges again. The plan leaves out `[100, 200)`.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/sched.zarr" \
      --write-mode direct \
      --slot-size 100 \
      --format table
    ```

    ```text
    group	slot_start	slot_end
    data	0	100
    data	200	300
    data	300	400
    data	400	500
    data	500	600
    data	600	700
    data	700	800
    data	800	900
    data	900	1000
    ```

=== "Python"

    {{ python_example("ProductZarr.slots", "scheduler-plan") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `JOB_COMPLETION_INDEX detected but no slot size; parallel mode NOT activated` | The worker has an index and no slot size. | Set `FIRECUBE_SLOT_SIZE`, or pass `--slot-size`. |
| `Existing entries for product '...' detected` | The run has no slot range, because you set no slot size. | Set the slot size. Then start the worker again. |
| A worker writes another range than you expect. | An explicit value takes precedence over a derived one. | Remove `--slot-start`, `--slot-end` and the variables `FIRECUBE_SLOT_START` and `FIRECUBE_SLOT_END`. |
| `slot range [...) misaligned` (exit 2) | The slot size splits a stored unit. | Use a multiple of the stored unit. See [Fix A Refused Slot Range](fix-refused-slot-range.md). |

## What's Next

- **Next task:** [Start And Verify Workers](start-workers.md) verifies the runs of every range.
- **Task:** [Write Static Arrays Once](write-static-arrays-once.md) restricts the static arrays to one worker.
- **Concept:** [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md) states which runs Firecube admits side by side.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every slot and ingest option.
