# Plan Slot Ranges

Operators use `firecube zarr slots` to plan the ranges that the workers of a Zarr product write. After this page, you can read a plan, choose a slot size and find the static owner of each group.

## Prerequisites

Preallocate the product first. See [Preallocate A Product](preallocate.md). The command writes nothing to the target.

## Read The Plan

```bash
firecube zarr slots <plugin> \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --slot-size 144 \
  --format table
```

Each row holds a group and a half-open range such as `[0, 144)`. Omit `--format table` to receive the JSON plan that schedulers use.

## Choose The Slot Size

The slot size must cover whole stored chunks or shards of every worker-written time-indexed array. It must also cover the chunks or shards that the time coordinate declares. It must cover those stored in the target for every worker-written array.

If an explicit `--slot-size` would split one, the command refuses it. The refusal names the multiple that the slot size needs.

If a plugin declares neither chunks nor shards, and no worker-written array of the target requires larger ranges, the command plans one range per slot. Pass `--slot-size` to choose a larger range.

## Plan A Large Product

The command writes each range as it computes it. The number of ranges does not change its memory use. The remaining-coverage intervals and the resolved index stay in memory.

A plan of more than 100,000 ranges prints one hint on stderr. A plan of more than 1,000,000 ranges is refused. The refusal names the range count, and the range count and slot size of each group. It also names the smallest `--slot-size` that gives an executable plan within the limit. If no such size exists, the refusal says so.

Use the size that the refusal names. To emit the plan anyway, add `--yes-i-really-mean-it`. The JSON costs about 390 bytes per range, so 44 million ranges are about 17 GB.

## Resume A Plan

Planning is resume-aware by default: completed ranges are excluded. Use `--no-resume` only when the scheduler must ignore the recorded coverage and emit the full range.

## Read The Static Owner

The JSON plan names one range per group as the static owner. Read it with:

```bash
firecube zarr slots <plugin> \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --slot-size 144 \
  --format json | jq '.groups[0].static_owner'
```

```json
{
  "slot_start": 0,
  "slot_end": 144
}
```

Use this value in [Write Static Arrays Once](start-workers.md#write-static-arrays-once). Exactly one worker then writes static arrays such as latitude and longitude grids.

## Failure Recovery

If the command refuses a plan, find the message in [Fix A Refused Slot Range](fix-refused-slot-range.md#refusals-of-a-plan).

## Next Steps

- **Next task:** [Start And Verify Workers](start-workers.md) - start one worker for each planned range
- **Task:** [Run Parallel Zarr Writes](run.md) - see the four steps in order
- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) - find a refusal message and its action
