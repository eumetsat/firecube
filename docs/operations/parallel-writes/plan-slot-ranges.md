# Plan Slot Ranges

Operators use this task to plan the slot ranges that the workers of a Zarr product write. After it, you hold a plan that gives each worker one range.

## Before You Begin

- Preallocate the product. See [Preallocate A Product](preallocate.md).
- Know the stored unit of every array that the workers write. A range must cover whole units. See [Slots](../../concepts/parallel-writes/slots.md).

The command reads the product and leaves the store unchanged. The examples run in the directory of the learning path, `/tmp/firecube-docs`, or any directory built the same way. Use your own plugin instead of `my_plugin`, one that declares `index_spec()` with a time axis. The output comes from an example run. On S3, substitute your target URI.

## Step 1: Read The Plan

Print the plan as a table. Each row holds a group and a half-open range such as `[0, 100)`. The command gives each range one stored unit.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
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

    {{ python_example("ProductZarr.slots", "plan") }}

Omit `--format table` to receive the JSON plan that schedulers read.

## Step 2: Choose The Slot Size

Pass `--slot-size` to plan larger ranges. The size must be a multiple of the stored unit of every worker-written array. The plan below holds one range for each 200 slots.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
      --write-mode direct \
      --slot-size 200 \
      --format table
    ```

    ```text
    group	slot_start	slot_end
    data	0	200
    data	200	400
    data	400	600
    data	600	800
    data	800	1000
    ```

=== "Python"

    {{ python_example("ProductZarr.slots", "plan-size") }}

## Step 3: Read The Static Owner

The JSON plan names one range of each group as the static owner. Give this range to the one worker that writes the static arrays.

=== "CLI"

    ```bash
    firecube zarr slots my_plugin \
      --target "file://${PWD}/out/cube.zarr" \
      --write-mode direct \
      --format json | jq ".groups[0].static_owner"
    ```

    ```json
    {
      "slot_start": 0,
      "slot_end": 100
    }
    ```

=== "Python"

    {{ python_example("ProductZarr.slots", "static-owner") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `--slot-size=150 not valid: group 'data' needs multiple of 100` (exit 2) | The size splits a stored unit. | Pass the multiple that the message names. |
| `cannot emit executable slots` | Recorded coverage leaves a range that no aligned range covers. | Follow the remediation in the message. Delete a span only when no worker is active. |
| Coverage cannot be read. | The storage, the credentials or the control plane failed. | Fix the failure. Do not use `--no-resume` as a shortcut. |
| `the plan has N ranges, more than the limit of 1000000` | The plan exceeds the range ceiling. | Pass the `--slot-size` that the message names. To emit the plan anyway, add `--yes-i-really-mean-it`. |
| A hint on stderr names more than 100000 ranges. | The plan is large but within the ceiling. | Pass a larger `--slot-size`, or derive the ranges as in [Derive Slot Ranges From A Scheduler Index](derive-slot-ranges-from-a-scheduler-index.md). |
| The plan omits a range that you want to run again. | The plan leaves out ranges that completed runs cover. | Add `--no-resume` to plan the full extent. |
| `Plugin '...' does not support slot-range planning` | The plugin is not a [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. | Choose a plugin that subclasses it. |

## What's Next

- **Next task:** [Start And Verify Workers](start-workers.md) starts one worker for each planned range.
- **Task:** [Write Static Arrays Once](write-static-arrays-once.md) gives the static owner to one worker.
- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) finds a refusal message and its action.
- **Concept:** [Slots](../../concepts/parallel-writes/slots.md) defines a slot and a slot range.
- **Reference:** [`firecube zarr slots`](../../reference/cli.md) lists every option.
