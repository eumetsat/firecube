# Consolidate The Time Coordinate Of A Zarr Product

This page is for operators who hold a local Zarr product whose time coordinate has one chunk for each slot. After it, you can rewrite that coordinate into dense chunks with `firecube zarr consolidate-time-coord` and check the result. The command seals the cube.

Do not run the command on a cube that must take more ingest. The help text of the command states that the cube becomes read-only for further ingest. It also states that only a restore from a backup reverses the operation.

This command is not `firecube zarr metadata consolidate`. That command refreshes the consolidated metadata image. See [Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md).

## Prerequisites

- Install Firecube and activate its virtual environment.
- Make sure that the product is on `file://` storage. The command refuses `s3://`.
- Stop every writer of the product. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the product records a label. See [Product Label](../../concepts/product-label.md).
- Make sure that the product holds Zarr v3 documents only. The command refuses a Zarr v2 store, a dry run included. See [Upgrade A Zarr v2 Store To v3](upgrade/index.md).
- Make a backup that you can restore. See [Archive Operations](../archive/index.md). A snapshot holds no chunk bytes, so it cannot undo the rewrite.
- Make sure that the time coordinate is a 1-D datetime array with the chunk shape `(1,)`.

## Procedure

The example uses a product, `MY_PRODUCT`, whose coordinate `time` holds 8 slots in 8 chunks.

1. Preview the run. A dry run rewrites nothing and records nothing. It prints the proposal for each group:

   ```bash
   firecube zarr consolidate-time-coord \
     --target "file:///data/products/MY_PRODUCT.zarr" \
     --dry-run
   ```

   Expected output. The timestamp varies:

   ```text
   Group /time:
     Current chunks: (1,)
     Current attrs: {}
     Proposed chunks: (8,)
     Markers to stamp: firecube_preallocated=True, firecube_consolidated_at=2026-12-01T13:12:06.387920+00:00
     Atomic strategy: local sibling rename
     Drift status: CLEAN (no reference index — value-preserving mode)
   Summary:
     Total groups scanned: 1
     Groups eligible for consolidation: 1
     Groups already sealed: 0
     Groups blocked by drift: 0
   ```

   If drift blocks a group, the dry run exits 1. Remove the cause before the real run. See [Failure Recovery](#failure-recovery).

2. Run the consolidation:

   ```bash
   firecube zarr consolidate-time-coord \
     --target "file:///data/products/MY_PRODUCT.zarr"
   ```

   Expected output:

   ```text
   Group /: consolidated /time chunks (1,) -> (8,)
   ```

3. Check the result. Read the chunk shape and the markers of the coordinate:

   ```python
   import zarr

   group = zarr.open_group("/data/products/MY_PRODUCT.zarr", mode="r", use_consolidated=False)
   print(group["time"].chunks, group["time"].attrs["firecube_preallocated"])
   ```

   ```text
   (8,) True
   ```

4. Run the command again. Check that nothing remains to do. The command exits 0 and rewrites nothing:

   ```text
   Group /: already sealed, skipping
   ```

## Choose The Options

- `--dry-run` reports the proposals and changes nothing.
- `--chunk-size` sets the chunk length of the rewritten coordinate. It must be a positive integer. If you omit it, the command computes the length from the length of the axis.
- `--time-dim` names the time dimension. If you omit it, the command reads the name of each group from the resolved-index record. Then it looks for one 1-D datetime array in the group. Pass the option if the group holds several candidates.

The command takes no `--write-mode` and no `--yes-i-really-mean-it`. [`firecube zarr consolidate-time-coord`](../../reference/cli.md#firecube-zarr-consolidate-time-coord) lists every option with its default.

Do not pass `--storage-anonymous`. The command rewrites arrays, and the flag is for reading public buckets. The command does not refuse the flag.

## Run Changes

The command walks the root group and every group below it. It stages the new coordinate as a sibling named `<coordinate>.consolidating`. Then it replaces the original array with the sibling.

It stamps `firecube_preallocated` and `firecube_consolidated_at` on the new coordinate. It records the consolidated groups in the control plane. It rebuilds the consolidated metadata image of each group that carries one. It creates no image.

The command checks the exclusive maintenance claim once, when it starts. It takes no claim. A dry run skips the check.

## Failure Recovery

Five refusals come before the first write: `s3://`, a missing label, a bad `--chunk-size`, a held claim and a Zarr v2 store. The refusal for `s3://` and for a bad `--chunk-size` exits 1. The refusal for a missing label exits 2.

The command checks each group when it reaches it, so a group can refuse after an earlier group changed. Four refusals work in this way:

- A group lacks the time coordinate that `--time-dim` names. This refusal exits 2.
- A group holds several candidates. This refusal exits 2.
- A group differs from the resolved-index record.
- A group carries `firecube_coord_managed`.

The command does not roll back. Run the dry run first. It makes the same per-group checks and writes nothing. If a real run refuses part way, the earlier groups stay rewritten and sealed. Fix the cause, then run the command again. The rerun skips each sealed group. To undo the rewrite, restore the backup.

| Symptom | Meaning | Recovery |
|---|---|---|
| `remote (s3) consolidate-time-coord is not currently supported` | The product is on `s3://`. Crash recovery there is not atomic. | Use a product on `file://`. No option lifts the refusal. |
| `records no product label. Record one with firecube adopt` | The store records no label. | Run `firecube adopt`. Run the command again. |
| `no group has a time coordinate; pass --time-dim to name the time dimension.` | Discovery found no time coordinate in any group. | Pass `--time-dim` with the name of the time dimension. |
| `multiple time-coord candidates` | A group holds several datetime arrays. | Pass `--time-dim` with the name of one of them. |
| `expected time coord '…' (source: explicit) not present in group` | The group has no array of the name that `--time-dim` gives. | Pass the name that the group holds. |
| `--chunk-size must be a positive integer.` | The value is 0 or negative. | Pass a positive integer. |
| `differs from the WAL resolved-index record` | The values of the coordinate differ from the resolved-index record. A dry run counts the group as blocked by drift. | Do not force the run. Compare the coordinate with the record. See [Verify The Resolved Index](resolved-index/verify.md). |
| `carries firecube_coord_managed` | The engine owns the observed values of the coordinate. | Do not consolidate this cube. The command refuses it. |
| `active write claim(s) exist` | Another owner holds the exclusive maintenance claim. | Follow [Recover Runs And Claims](../chunk-manager/recover.md). |

## Resume After An Interrupt

If a local run stops part way, run the same command again. The rerun detects the partial state, completes it and keeps the values of the coordinate.

A dry run names the state. `Recovery state: partial pre-swap` means that a stale sibling exists next to the original. The rerun removes the sibling and starts the rewrite again. `Recovery state: partial post-delete` means that only the sibling exists. The rerun renames it onto the coordinate and stamps the markers.

## Next Steps

- **Next task:** [Validate A Zarr Group](validate.md) validates the group after the rewrite.
- **Task:** [Preallocate A Product](../parallel-writes/preallocate.md) shows the markers that preallocation stamps.
- **Task:** [Zarr Products](index.md) helps you choose another command for a finished product.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md#commands-that-only-check) explains how the command checks the claim.
