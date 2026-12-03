# Fix A Refused Slot Range

This page is for operators whose `firecube zarr slots` or `firecube ingest` refuses a slot range or blocks a plan. After it, you can fix the range and run it again. Find the message in the tables, apply the action and run the range again. The page assumes that you already run parallel writes as in [Run Parallel Zarr Writes](run.md).

For the reasons behind a refusal, read [Chunk Ownership](../../concepts/output-formats/zarr/chunk-ownership.md). To see a refusal on a local store, follow [Fix A Chunk Ownership Refusal](fix-chunk-ownership-refusal.md).

## Plan Ranges That Fit

Most refusals have one cause. The slot range splits a stored chunk or shard of an array that the workers write.

1. Plan the ranges with `firecube zarr slots`:

   ```bash
   firecube zarr slots <plugin> \
     --target file:///data/products/my_product.zarr \
     --product-name my_product \
     --storage-type local \
     --storage-driver fsspec \
     --write-mode direct \
     --format table
   ```

2. Start one worker for each planned range.

If you pass `--slot-size`, the command refuses a size that splits a stored unit. The refusal names the multiple that the size needs. See [Plan Slot Ranges](plan-slot-ranges.md).

## Refusals Of A Plan

`firecube zarr slots` refuses to emit ranges when it cannot prove that the writes are disjoint and chunk-aligned.

| Message or symptom | Cause | Action |
|---|---|---|
| `cannot emit executable slots` | A recorded run holds coverage that blocks a range. | Inspect the run that recorded the coverage. Delete a span only after you confirm that no worker is active. |
| Coverage cannot be read. | The storage, the credentials or the control plane failed. | Fix the failure. Do not use `--no-resume` as a shortcut. |
| An overlapping range is active. | Another worker holds a run on the range. | Wait for the worker. |

If the process of an overlapping run no longer exists, abandon the run:

```bash
firecube chunks runs abandon \
  --target <product-uri> \
  --run-id <id> \
  --reason <text>
```

Do not abandon a run while its process still runs.

## Refusals Of A Worker

Three refusals come before the first write of a worker and leave the product unchanged. They are the `misaligned` range, the `engine-owned arrays` message and the `puts slots` message.

The refusal `WriteIntentRangeError` can come in any batch of a direct write. A refusal in a later batch leaves the earlier batches of the same worker written. If a later batch refuses, follow [Resume After A Failed Batch](../chunk-manager/recover-failed-batch.md).

| Message or symptom | Cause | Action |
|---|---|---|
| `slot range [...) misaligned` | The range does not fit the declared chunk or shard layout. | Use the aligned range that the message names. Plan ranges with `firecube zarr slots`. |
| `puts slots [...) in one chunk object` and `holds only part of them` | The slot window splits a stored unit. This holds in both write modes. | Plan the windows with `firecube zarr slots`. The message says `shard` for a sharded array. |
| `WriteIntentRangeError` | The plugin emitted a write outside the range of the worker. | Fix the source filter or the index mapping of the plugin. |
| `engine-owned arrays [...] are not materialized` | Preallocation did not write the per-slot arrays, or it stopped early. | Run `firecube zarr preallocate` once with `--input-data`. |
| Preallocation reports a schema mismatch. | The plugin schema differs from the existing product. | Use the intended target. Or align the plugin schema with the product. |

## Refusals Of A Staged Run

A staged run promotes whole stored units. Firecube merges a unit that the run wrote in part when the merge is safe. It refuses the unit when the merge is not safe. A staged slot window never merges. See [Staged Runs](../../concepts/output-formats/zarr/chunk-ownership.md#staged-runs).

| Message | Cause | Action |
|---|---|---|
| `written only in part`, after `staged promotion replaces whole chunk objects` | The run wrote the unit with a strided write. Or the target outgrew a clipped unit. | Write every cell of the unit. Or use `--write-mode direct`. |
| `written only in part` and `offers no conditional write` | The target driver has no conditional write. | Use `--write-mode direct`. |
| `written only in part` and `MAX_MERGED_UNIT_BYTES` | The decoded unit exceeds 1 GiB. | Use `--write-mode direct`. |
| `written only in part` and `another layout than the workspace array` | The target array differs in dtype, chunks, shards, codecs, chunk key encoding or fill value. | Use `--write-mode direct`. |
| `staged promotion refused, target untouched` and `the target array has grown into it` | The target array grew into a clipped unit after the run started. | Run again when the writer of the target ends. |
| `staged promotion refused, target untouched` and `rerun with a fresh workspace` | A workspace object differs from the target, and no write of this run covers it. | Run again with a fresh workspace. |
| `has no source item for slots` | A staged slot window owns the unit, but its source does not fill the unit. | Supply a source item for every slot of the unit. Or use `--write-mode direct`. |

The first message adds `without an array document` when the target object has no array document. A staged run that resumes or runs with `force_reingest` can meet the same refusals.

## Next Steps

- **Concept:** [Chunk Ownership](../../concepts/output-formats/zarr/chunk-ownership.md) - understand why Firecube refuses these ranges
- **Task:** [Run Parallel Zarr Writes](run.md) - plan ranges and start workers
- **Task:** [Recover Runs And Claims](../chunk-manager/recover.md) - clear a claim that a kill left behind
