# Delete The Data Of A Span

Operators use this task to delete the data that one span wrote. After it, the time steps of the span read as `NaN` and carry the state 2, deleted. On a cube without a state array, the command deletes the chunk keys of the span. To delete the records of a product instead, see [Delete Span Records](delete-data-and-records.md).

## Before You Begin

- Stop every writer of the product. The command refuses while a run holds an attempt marker. See [Attempt Markers](../../concepts/runs-and-claims.md#attempt-markers).
- Keep the `.firecube/` directory with the product. Removing it discards the run history and the claim state.
- If the product is on S3, make the storage credentials available to the command.

The examples run in the directory of the learning path. The product is `out/scratch.zarr`, a scratch copy. This command writes it:

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/scratch.zarr" \
  --product-name quickstart_plugin \
  --write-mode direct
```

## Step 1: Find The Span

List the records of the product as JSON. The field `meta` of a record holds its `run_id` and its `batch_id`.

=== "CLI"

    ```bash
    firecube chunks list \
      --target "file://${PWD}/out/scratch.zarr" \
      --format json
    ```

    ```text
    [
      {
        "product": "quickstart_plugin",
        "key": "span_quickstart_plugin-host-a7520ca6980949d5bbb24e0fcb46e7fc_quickstart_plugin_batch_0000_default",
        "type": "span",
        "size": 0,
        "size_mb": 0.0,
        "timestamp": 1796382263.0124276,
        "datetime": "2026-12-04T12:04:23.012428",
        "manifest": "file:///tmp/firecube-docs/out/scratch.zarr/.firecube",
        "meta": {
          "plugin": "quickstart_plugin",
          "run_id": "quickstart_plugin-host-a7520ca6980949d5bbb24e0fcb46e7fc",
          "time_min": "2024-07-01T00:00:00",
          "time_max": "2024-07-01T18:00:00",
          "group": "default",
          "batch_id": "quickstart_plugin_batch_0000"
        }
      }
    ]
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-batches") }}

## Step 2: Preview The Deletion

Select the span with `--batch-id`. The options `--run-id`, `--group` and `--meta` select spans too. A dry run changes no record, no chunk and no state array.

=== "CLI"

    ```bash
    firecube chunks delete-span \
      --target "file://${PWD}/out/scratch.zarr" \
      --batch-id quickstart_plugin_batch_0000 \
      --dry-run
    ```

    ```text
    DRY RUN: would NaN-fill 1 spans and delete 0 chunk keys from storage
    ```

=== "Python"

    {{ python_example("ProductChunks.delete_span", "preview") }}

On a cube without a state array, the output counts the chunk keys that the command deletes.

## Step 3: Delete The Data

!!! warning "Deleted data cannot return"
    Read the counts of step 2 before this step.

Run the command again without `--dry-run`. Add `--yes-i-really-mean-it` to skip the question. Off a terminal, the command reads the answer from standard input. It exits 130 when the input is empty.

=== "CLI"

    ```bash
    firecube chunks delete-span \
      --target "file://${PWD}/out/scratch.zarr" \
      --batch-id quickstart_plugin_batch_0000 \
      --yes-i-really-mean-it
    ```

    ```text
    NaN-filled 1 spans and deleted 0 chunk keys from storage
    ```

=== "Python"

    {{ python_example("ProductChunks.delete_span", "run") }}

## Step 4: Verify The Result

List the records of the product. The span is no longer active.

=== "CLI"

    ```bash
    firecube chunks list --target "file://${PWD}/out/scratch.zarr"
    ```

    ```text
    No chunks found matching criteria.
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-deleted") }}

Read the data. The state 1 marks a time step that is present. The state 2 marks a deleted time step.

```bash
python -c "
import xarray as xr

ds = xr.open_zarr(\"out/scratch.zarr\", group=\"default\", consolidated=False)
print(ds[\"temperature_c\"].isel(latitude=0, longitude=0).values.tolist())
print(ds[\"firecube_timestamp_state\"].values.tolist())
"
```

```text
[nan, nan, nan, nan]
[2, 2, 2, 2]
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Cannot run delete_spans for product …: run(s) hold an attempt marker` (exit 1) | A run that has not ended holds a marker. | Run the command that the message prints, after you stop the writer. See [Recover After A Crash](../recover/recover-after-a-crash.md). |
| `No span records found matching criteria.` | No active span matches the options. | Read the records again in step 1. Add `--include-replaced` to retry after a partial failure. |
| `is already replaced by an in-place fill` in `Warnings` | An earlier run filled the span. The command skipped it. | Add `--force` only to fill the span again. |
| `is not time-chunk aligned; rerun with --force` in `Errors` (exit 1) | The span does not map to whole chunks. | Add `--force` only if the expanded deletion is acceptable. Preview it first. |
| `shares physical chunks with other active spans` in `Errors` (exit 1) | A forced deletion also destroys another span. | Run `--force --dry-run`. Read the `WARNING` line of each span. Then add `--yes-i-really-mean-it`. |
| `hold data in arrays the deletion writes` in `Errors` (exit 1) | Another active span stores data in the same arrays over the same slots. The deletion would delete its data. | Ingest the slots again with `--option force_reingest=true`. |
| `does not contain expected time dimension` | The cube uses a custom time dimension. | Pass `--time-dim <name>` with the name that the cube uses. |
| `explicit time dimension … contradicts` | `--time-dim` differs from the span record or the cube. | Leave out `--time-dim`. |
| `Errors: <n>` after the counts (exit 1) | A payload change failed. The command recorded nothing for that span. | Run `firecube chunks list`. Fix the cause. Run the command again. |

## What's Next

- **Next task:** [Reingest A Range](reingest-a-range.md) writes the deleted range again.
- **Task:** [Delete Span Records](delete-data-and-records.md) deletes the records of a product.
- **Task:** [List Records](list-records.md) finds the spans before a deletion.
- **Concept:** [Control Plane](../../concepts/control-plane.md) explains the span record.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `chunks delete-span`.
