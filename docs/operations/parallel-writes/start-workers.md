# Start And Verify Workers

Operators use this task to write the planned ranges of a Zarr product, one worker for each range. After it, every range has a completed run.

## Before You Begin

- Preallocate the product. See [Preallocate A Product](preallocate.md).
- Plan the ranges. See [Plan Slot Ranges](plan-slot-ranges.md).
- Give each worker one range of the plan. Start the workers as separate processes, on one host or on several.

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. Use your own plugin instead of `my_plugin`, one that declares `index_spec()` with a time axis. The output comes from an example run. On S3, substitute your target URI.

## Step 1: Start The Worker Of The First Range

Pass the range, the group and the write mode to the worker. The worker owns the slots from `--slot-start` up to, but not including, `--slot-end`. The summary lines show the files that the worker processed.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
      --write-mode direct \
      --slot-start 0 \
      --slot-end 100 \
      --slot-group data 2>/dev/null | jq -c "{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}"
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "worker-first") }}

For a plugin with one group, you can omit `--slot-group`.

## Step 2: Start The Worker Of The Next Range

Start one more process for each range. The ranges never overlap, so the workers can run at the same time.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
      --write-mode direct \
      --slot-start 100 \
      --slot-end 200 \
      --slot-group data 2>/dev/null | jq -c "{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}"
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "worker-second") }}

Each process takes its engine options with `--option`. The table lists the three worker options.

| Option | What it runs | Default |
|---|---|---|
| `pipeline_workers` | Threads that prepare whole batches. A value of 2 or more runs batches in parallel. | 1 |
| `extract_workers` | Workers that unpack the source archives of one batch. | 4 |
| `upload_workers` | Workers that upload the staged output after the pipeline ends. | 4 |

The options `pipeline_workers` and `extract_workers` multiply when both exceed 1. See [`EngineConfig`][firecube.plugin_sdk.EngineConfig]. To measure the effect of a value, see [Measure A Slow Run](../tune-performance/measure-a-slow-run.md).

## Step 3: Verify The Runs

List the runs after the workers end. Each range has one run with the status `complete`.

=== "CLI"

    ```bash
    firecube chunks runs list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Scope
    --------------------------------------------------------------------------------------
    my_plugin-host-e837a74dc7a8455095872b5ebe91c832__group=data__slot=0-100 complete   active   2     14     data:[0,100)
    my_plugin-host-9aac230b97734f46a4afdbc89115bc90__group=data__slot=100-200 complete   active   2     14     data:[100,200)
    preallocate:e01d4740c08d400f         complete   active   2     3      [0,1000)
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-worker-runs") }}

## Step 4: Plan The Remaining Ranges

Plan again. The plan leaves out the ranges that completed runs cover. The plan is empty when completed runs cover every range.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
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

    {{ python_example("ProductZarr.slots", "plan-remaining") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `slot range [...) misaligned` (exit 2) | The range does not fit the stored units. | Use the aligned range that the message names. See [Fix A Refused Slot Range](fix-refused-slot-range.md). |
| `Non-terminal run(s) [...] exist for product` | An earlier run has not ended, and this run has no slot range. | Give the worker a slot range. If the process of the earlier run is gone, see [Recover After A Crash](../recover/recover-after-a-crash.md). |
| `Existing entries for product '...' detected` | The run has no slot range, and the product holds data. | Give the worker `--slot-start` and `--slot-end`. |
| A warning `JOB_COMPLETION_INDEX detected but no slot size` | The run has no slot size, so Firecube derives no slot range. | Set `FIRECUBE_SLOT_SIZE`. See [Derive Slot Ranges From A Scheduler Index](derive-slot-ranges-from-a-scheduler-index.md). |
| `Slot ranges are only supported for DirectZarrIngestor plugins` | The plugin is a [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] or a [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor]. | Remove the slot flags, or choose a [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] plugin. |
| A killed worker leaves a run or a claim behind. | The control plane still records the run. | See [Recover After A Crash](../recover/recover-after-a-crash.md). |

## What's Next

- **Next task:** [Write Static Arrays Once](write-static-arrays-once.md) restricts the static arrays to one worker.
- **Next task:** [Derive Slot Ranges From A Scheduler Index](derive-slot-ranges-from-a-scheduler-index.md) lets a scheduler assign the ranges.
- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) finds a refusal message and its action.
- **Concept:** [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md) states which runs Firecube admits side by side.
- **Reference:** [`firecube ingest`](../../reference/cli.md) lists every slot and ingest option.
