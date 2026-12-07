# Consolidate The Time Coordinate

Operators use this task to rewrite the time coordinate of a local Zarr product into dense chunks. After it, the coordinate has few chunks, and the cube refuses further ingest.

!!! warning "The command seals the cube"
    Do not run the command on a cube that must take more ingest. Only a restore from a backup reverses it.

## Before You Begin

- Stop every writer of the product. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the product is on `file://` storage. The command refuses `s3://`.
- Make sure that the product records a label. See [Product Label](../../concepts/product-label.md).
- Make sure that the product holds Zarr v3 documents only. The command refuses a Zarr v2 store, a dry run included. See [Run The Zarr v2 To v3 Upgrade](upgrade/run.md).
- Make a backup that you can restore. See [Create A Full Archive](../archive/create-a-full-archive.md). A snapshot holds no chunk bytes, so it cannot undo the rewrite.
- Make sure that the time coordinate is a 1-D datetime array with the chunk shape `(1,)`.

The examples run in the directory of the learning path. They use a sample cube, `out/slot_time.zarr`, with a coordinate `time` of 8 slots in 8 chunks. Create it:

```bash
python - <<"PY"
import numpy as np
import zarr

root = zarr.open_group("out/slot_time.zarr", mode="w")
group = root.require_group("data")
epoch = np.datetime64("2024-01-01T00:00:00", "ns")
values = epoch + np.arange(8, dtype=np.int64) * np.timedelta64(600_000_000_000, "ns")
group.create_array("time", data=values, chunks=(1,), dimension_names=("time",))
PY
```

Record the label of the sample cube:

```bash
firecube adopt \
  --target "file://${PWD}/out/slot_time.zarr" \
  --product-name slot_time \
  --yes-i-really-mean-it
```

```text
adopted the store as product slot_time (run adopt-0ad73145-38f7-43a9-8f2d-f723ff3702df, Zarr format 3)
```

## Step 1: Preview The Rewrite

A dry run reads the coordinate and leaves the stored values unchanged. It prints the proposal for each group. The timestamp varies. The command takes these options:

- `--chunk-size` sets the chunk length of the rewritten coordinate. It must be a positive integer. The default derives the length from the length of the axis.
- `--time-dim` names the time dimension. The default reads the name of each group from the resolved-index record, and then looks for one 1-D datetime array in the group. Pass the option if the group holds several candidates.

=== "CLI"

    ```bash
    firecube zarr consolidate-time-coord \
      --target "file://${PWD}/out/slot_time.zarr" \
      --dry-run
    ```

    ```text
    Group /: no time coord, skipping
    Group /data/time:
      Current chunks: (1,)
      Current attrs: {}
      Proposed chunks: (8,)
      Markers to stamp: firecube_preallocated=True, firecube_consolidated_at=2026-12-04T10:17:49.128611+00:00
      Atomic strategy: local sibling rename
      Drift status: CLEAN (no reference index — value-preserving mode)
    Summary:
      Total groups scanned: 2
      Groups eligible for consolidation: 1
      Groups already sealed: 0
      Groups blocked by drift: 0
    ```

=== "Python"

    {{ python_example("ProductZarr.consolidate_time_coord", "preview") }}

If drift blocks a group, the dry run exits 1. Fix the cause before the real run. See [Failure Recovery](#failure-recovery).

## Step 2: Consolidate The Coordinate

Run the command without `--dry-run`. The command walks the root group and every group below it. It stages each new coordinate as a sibling named `<coordinate>.consolidating`, and then replaces the original array. It stamps `firecube_preallocated` and `firecube_consolidated_at` on the new coordinate. It rebuilds the consolidated metadata image of each group that carries one.

=== "CLI"

    ```bash
    firecube zarr consolidate-time-coord \
      --target "file://${PWD}/out/slot_time.zarr"
    ```

    ```text
    Group /: no time coord, skipping
    Group /data: consolidated /data/time chunks (1,) -> (8,)
    ```

=== "Python"

    {{ python_example("ProductZarr.consolidate_time_coord", "consolidate") }}

The command reads the exclusive maintenance claim of another owner once, when it begins. It takes no claim.

## Step 3: Read The Result

Read the chunk shape and the marker of the coordinate:

```bash
python - <<"PY"
import zarr

group = zarr.open_group("out/slot_time.zarr", mode="r", use_consolidated=False)["data"]
print(group["time"].chunks, group["time"].attrs["firecube_preallocated"])
PY
```

```text
(8,) True
```

## Step 4: Run The Command Again

Run the command once more to see that nothing remains. The command exits 0 and leaves the stored values unchanged:

=== "CLI"

    ```bash
    firecube zarr consolidate-time-coord \
      --target "file://${PWD}/out/slot_time.zarr"
    ```

    ```text
    Group /: no time coord, skipping
    Group /data: already sealed, skipping
    ```

=== "Python"

    {{ python_example("ProductZarr.consolidate_time_coord", "again") }}

## Failure Recovery

Five refusals come before the first write: `s3://`, a missing label, a bad `--chunk-size`, a held claim and a Zarr v2 store. The command examines each group when it reaches it. A group can refuse after an earlier group changed. The command does not roll back. Fix the cause and run the command again. The rerun skips each sealed group.

| Symptom | Meaning | Recovery |
|---|---|---|
| `remote (s3) consolidate-time-coord is not currently supported` (exit 1) | The product is on `s3://`. | Use a product on `file://`. No option lifts the refusal. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. Run the command again. |
| `no group has a time coordinate; pass --time-dim` (exit 1) | Discovery found no datetime coordinate in any group. | Pass `--time-dim` with the name of the time dimension. |
| `multiple time-coord candidates` (exit 2) | A group holds several datetime arrays. | Pass `--time-dim` with the name of one of them. |
| `differs from the WAL resolved-index record` | The values of the coordinate differ from the resolved-index record. A dry run counts the group as blocked by drift. | Compare the coordinate with the output of `firecube zarr index show`. |
| `carries firecube_coord_managed` | The engine owns the observed values of the coordinate. | Leave this cube as it is. The command refuses it. |
| `active write claim(s) exist` (exit 1) | Another owner holds the exclusive maintenance claim. | Follow [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md). |
| `Recovery state: partial pre-swap` in a dry run | A killed run left a stale sibling next to the original. | Run the command. It deletes the sibling and begins the rewrite again. |
| `Recovery state: partial post-delete` in a dry run | A killed run left only the sibling. | Run the command. It renames the sibling onto the coordinate and stamps the markers. |

## What's Next

- **Next task:** [Validate A Zarr Group](validate.md) validates the group after the rewrite.
- **Task:** [Refresh The Consolidated Metadata](consolidate-metadata.md) refreshes the metadata image, which is another command.
- **Task:** [Preallocate A Product](../parallel-writes/preallocate.md) shows the markers that preallocation stamps.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains which writers a maintenance claim refuses.

