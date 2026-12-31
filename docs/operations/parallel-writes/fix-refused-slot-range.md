# Fix A Refused Slot Range

Operators use this task when `firecube zarr slots` or `firecube ingest` refuses a slot range. After it, the range fits the stored units and its worker runs.

## Before You Begin

- Read the message of the refusal. The tables in Failure Recovery list each message with its cause.
- Stop every worker that writes the range, and every process that holds a claim on it. See [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md).
- For the reason behind a refusal, see [Slots](../../concepts/parallel-writes/slots.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. The product `out/fix.zarr` is preallocated. Use your own plugin instead of `my_plugin`, one that declares `index_spec()` with a time axis. The output comes from an example run. On S3, substitute your target URI.

## Step 1: Plan Ranges That Fit

Most refusals have one cause. The range splits a stored chunk or shard of an array that the workers write. Plan the ranges again. Firecube sizes each range to a whole unit.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/fix.zarr" \
      --write-mode direct \
      --format table
    ```

    ```text
    data 0 100
    data 100 200
    data 200 300
    data 300 400
    data 400 500
    data 500 600
    data 600 700
    data 700 800
    data 800 900
    data 900 1000
    ```

=== "Python"

    {{ python_example("ProductZarr.slots", "fix-plan") }}

## Step 2: Run A Planned Range

Start the worker with one planned range. The refused range never reaches this command.

=== "CLI"

    ```bash
    firecube ingest my_plugin \
      --target "file://${PWD}/out/fix.zarr" \
      --write-mode direct \
      --slot-start 0 \
      --slot-end 100 \
      --slot-group data 2>/dev/null | jq -c "{files_processed: .metrics.pipeline.files_processed, batches_failed: .metrics.pipeline.batches_failed}"
    ```

    ```text
    {"files_processed":100,"batches_failed":0}
    ```

=== "Python"

    {{ python_example("Product.ingest", "fix-worker") }}

## Step 3: Verify The Range

Plan again. The plan leaves out the range that the worker wrote.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/fix.zarr" \
      --write-mode direct \
      --format table
    ```

    ```text
    group	slot_start	slot_end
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

    {{ python_example("ProductZarr.slots", "fix-remaining") }}

## Failure Recovery

### Refusals Of A Plan

`firecube zarr slots` refuses to emit ranges that it cannot prove disjoint and aligned.

| Symptom | Meaning | Recovery |
|---|---|---|
| `cannot emit executable slots` | A recorded run holds coverage that blocks a range. | Inspect the run that recorded the coverage. Delete a span only when no worker is active. |
| Coverage cannot be read. | The storage, the credentials or the control plane failed. | Fix the failure. Do not use `--no-resume` as a shortcut. |
| An overlapping range is active. | Another worker holds a run on the range. | Wait for the worker. `resume_existing` and `force_reingest` do not admit a range beside a live run. |
| The process of an overlapping run no longer exists. | A kill left the run in the status `started`. | Run `firecube chunks runs abandon --target <product-uri> --run-id <id> --reason <text> --yes-i-really-mean-it`. Run it only when the process is gone. |

### Refusals Of A Worker

Three refusals come before the first write of a worker and leave the product unchanged. They are the `misaligned` range, the `engine-owned arrays` message and the `puts slots` message.

| Symptom | Meaning | Recovery |
|---|---|---|
| `slot range [...) misaligned` (exit 2) | The range does not fit the declared chunk or shard layout. | Use the aligned range that the message names. Plan ranges with `firecube zarr slots`. |
| `puts slots [...) in one chunk object` and `holds only part of them` | The slot window splits a stored unit. This holds in both write modes. | Plan the windows with `firecube zarr slots`. The message says `shard` for a sharded array. |
| [`WriteIntentRangeError`][firecube.plugin_sdk.WriteIntentRangeError] | The plugin emitted a write outside the range of the worker. | Fix the source filter or the index mapping of the plugin. |
| `engine-owned arrays [...] are not materialized` | Preallocation did not write the per-slot arrays, or it stopped early. | Run `firecube zarr preallocate` with `--input-data`. See [Preallocate A Product](preallocate.md). |

A [`WriteIntentRangeError`][firecube.plugin_sdk.WriteIntentRangeError] can come in any batch of a direct write. A refusal in a later batch leaves the earlier batches of the worker written. Then follow [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md).

### Refusals Of A Staged Run

A staged run promotes whole stored units. Firecube merges a unit that the run wrote in part when the merge is safe. A staged slot window never merges. See [Stored Units](../../concepts/parallel-writes/stored-units.md#staged-runs).

| Symptom | Meaning | Recovery |
|---|---|---|
| `written only in part`, after `staged promotion replaces whole chunk objects` | The run wrote the unit with a strided write, or the target outgrew a clipped unit. | Write every cell of the unit, or use `--write-mode direct`. |
| `written only in part` and `offers no conditional write` | The driver of the target has no conditional write. | Use `--write-mode direct`. |
| `staged promotion refused, target untouched` and `has grown into it` | The target array grew into a clipped unit after the run started. | Run again when the writer of the target ends. |
| `staged promotion refused, target untouched` and `rerun with a fresh workspace` | A workspace object differs from the target, and no write of this run covers it. | Run again with a fresh workspace. |
| `has no source item for slots` | A staged slot window owns the unit, and its source does not fill the unit. | Supply a source item for every slot of the unit, or use `--write-mode direct`. |

## What's Next

- **Task:** [Plan Slot Ranges](plan-slot-ranges.md) chooses the slot size of the plan.
- **Task:** [Recover After A Crash](../recover/recover-after-a-crash.md) clears a run or a claim that a kill left behind.
- **Concept:** [Slots](../../concepts/parallel-writes/slots.md) explains why Firecube refuses these ranges.
- **Reference:** [`firecube zarr slots`](../../reference/cli.md) lists every option.
