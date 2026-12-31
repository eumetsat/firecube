# Run Parallel Zarr Writes

Operators use this tutorial to preallocate a Zarr store, plan its slot ranges and run two workers against it. Each step has its own task page. This tutorial chains the steps on one scratch store and shows every output.

## Before You Begin

- Use a plugin that subclasses [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. The examples call it `my_plugin`.
- Read [How Parallel Writes Stay Safe](../../concepts/parallel-writes/index.md) once.

The outputs come from an example plugin. It declares the group `data` with 1000 slots and stores 100 slots in each chunk. Your numbers differ.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The tutorial writes the scratch store `out/parallel.zarr`.

## Step 1: Preallocate The Product

Create the shared schema before a worker runs. [Preallocate A Product](preallocate.md) covers the options.

=== "CLI"

    ```bash
    firecube zarr preallocate my_plugin \
      --target "file://${PWD}/out/parallel.zarr" \
      --write-mode direct
    ```

    ```text
    resolved index: created
    array data/data: created
    array data/lat: created
    array data/timestamp: created (regular coord materialization)
    {
      "status": "ok",
      "plugin": "my_plugin",
      "product": "my_product",
      "target": "file:///tmp/firecube-docs/out/parallel.zarr",
      "groups": {
        "data": 1000
      }
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.preallocate", "run-preallocate") }}

## Step 2: Plan The Slot Ranges

Print the plan before you run a worker. Each row holds a group and a half-open range. [Plan Slot Ranges](plan-slot-ranges.md) covers the slot size.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/parallel.zarr" \
      --write-mode direct \
      --format table
    ```

    ```text
    group	slot_start	slot_end
    data	0	100
    data	100	200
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

    {{ python_example("ProductZarr.slots", "run-plan") }}

## Step 3: Run The First Worker

Pass one range to the worker. The worker owns the slots from `--slot-start` up to, but not including, `--slot-end`. The summary shows the files that the worker processed.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/parallel.zarr" \
      --write-mode direct \
      --slot-start 0 \
      --slot-end 100 \
      --slot-group data 2>/dev/null | jq -c '{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}'
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "run-worker-first") }}

## Step 4: Run The Second Worker

Run one more process for the next range. The ranges never overlap, so the workers can run at the same time. A scheduler runs one process for each range. [Start And Verify Workers](start-workers.md) covers the worker options.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/parallel.zarr" \
      --write-mode direct \
      --slot-start 100 \
      --slot-end 200 \
      --slot-group data 2>/dev/null | jq -c '{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}'
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "run-worker-second") }}

## Step 5: Verify The Runs

List the runs after the workers end. Each range has one run with the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/parallel.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Scope
    --------------------------------------------------------------------------------------
    my_plugin-host-5d8a1511f336485bb43bd6d7f60a0d9d__group=data__slot=0-100 complete   active   2     14     data:[0,100)
    my_plugin-host-d717c21fdfd84d168b2e582aa803b528__group=data__slot=100-200 complete   active   2     14     data:[100,200)
    preallocate:61cffd5809c04956         complete   active   2     3      [0,1000)
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "run-list-runs") }}

## Step 6: Plan The Remaining Ranges

Plan again. The plan leaves out the ranges that completed runs cover. Run one worker for each row that remains.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/parallel.zarr" \
      --write-mode direct \
      --format table
    ```

    ```text
    group	slot_start	slot_end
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

    {{ python_example("ProductZarr.slots", "run-plan-remaining") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Completed spans overlap new slot_range=…` (exit 1) | A completed run already covers the range. | Run only the ranges of the plan from step 6. |
| `Existing entries for product … detected` (exit 1) | The command has no slot range, and the store holds data. | Add `--slot-start`, `--slot-end` and `--slot-group`. |
| `slot range […) misaligned` (exit 2) | The range splits a stored unit. | Use the aligned range that the message names. See [Fix A Chunk Ownership Refusal](fix-chunk-ownership-refusal.md). |
| A killed worker leaves a run that has not ended. | The control plane still records the run. | See [Recover After A Crash](../recover/recover-after-a-crash.md). |

## What's Next

- **Next task:** [Write Static Arrays Once](write-static-arrays-once.md) restricts the static arrays to one worker.
- **Next task:** [Derive Slot Ranges From A Scheduler Index](derive-slot-ranges-from-a-scheduler-index.md) lets a scheduler assign the ranges.
- **Task:** [Fix A Chunk Ownership Refusal](fix-chunk-ownership-refusal.md) causes a refusal on a scratch store and fixes it.
- **Concept:** [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md) states which runs Firecube admits side by side.
- **Reference:** [`firecube ingest`](../../reference/cli.md) lists every slot and ingest option.

## Clean Up

Remove the scratch store:

```bash
rm -r out/parallel.zarr
```
