# Write Static Arrays Once

Operators use this task to make exactly one worker write the static arrays of a Zarr product. After it, the other workers skip arrays such as latitude and longitude grids.

## Before You Begin

- Preallocate the product and plan the ranges. See [Preallocate A Product](preallocate.md) and [Plan Slot Ranges](plan-slot-ranges.md).
- Read the static owner of each group from the plan. See [Step 3 of Plan Slot Ranges](plan-slot-ranges.md#step-3-read-the-static-owner).
- Give both flags of this page to every worker of the product.

A static array does not move with the time axis, so by default every worker writes it. The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The product `out/static.zarr` is preallocated. Use your own plugin instead of `my_plugin`, one that declares `index_spec()` with a time axis. The output comes from an example run. On S3, substitute your target URI.

## Step 1: Start The Owner Worker

Add `--suppress-static-emission-for-non-owner` and `--static-owner-slot-start`. The worker whose `--slot-start` equals the owner value writes the static arrays. The log of this worker goes to `owner.log`.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/static.zarr" \
      --write-mode direct \
      --slot-start 0 \
      --slot-end 100 \
      --slot-group data \
      --suppress-static-emission-for-non-owner \
      --static-owner-slot-start 0 \
      2>owner.log | jq -c "{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}"
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "static-owner-worker") }}

## Step 2: Start Every Other Worker

Pass the same two flags and the same owner value. Only `--slot-start` and `--slot-end` change. The log of this worker goes to `other.log`.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/static.zarr" \
      --write-mode direct \
      --slot-start 100 \
      --slot-end 200 \
      --slot-group data \
      --suppress-static-emission-for-non-owner \
      --static-owner-slot-start 0 \
      2>other.log | jq -c "{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}"
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "static-other-worker") }}

## Step 3: Verify The Skipped Writes

A worker that skips a static write logs one warning. List the logs that hold the warning. Only the log of the non-owner worker must appear.

```bash
grep -l "static write suppressed" owner.log other.log
```

```text
other.log
```

Read the warning in the log of the non-owner worker:

```bash
jq -r .message other.log | grep "static write suppressed" | sort -u
```

```text
static write suppressed as non-owner: group=data array=lat slot_start=100 owner=0
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `suppress_static_emission_for_non_owner=True requires static_owner_slot_start` | A worker has the suppress flag and no owner value. | Add `--static-owner-slot-start <slot>` to the worker. |
| `suppress_static_emission_for_non_owner=True requires slot_start to be set` | A worker has the suppress flag and no slot range. | Add `--slot-start` and `--slot-end`. |
| Every worker writes the static arrays. | A worker runs without the suppress flag. | Add both flags to every worker. |
| No worker writes the static arrays. | No worker has a `--slot-start` equal to the owner value. | Use the `static_owner` value of the plan. |
| The owners differ between groups. | The plan holds one owner for each group. | Give each worker run one `--slot-group` and that group's owner. |

## What's Next

- **Next task:** [Derive Slot Ranges From A Scheduler Index](derive-slot-ranges-from-a-scheduler-index.md) lets a scheduler assign the ranges.
- **Task:** [Start And Verify Workers](start-workers.md) verifies the runs of every range.
- **Concept:** [Slots](../../concepts/parallel-writes/slots.md) defines a slot and a slot range.
- **Reference:** [`firecube ingest`](../../reference/cli.md) lists every slot and ingest option.
