# Slots

Plugin authors and operators who plan parallel slot ranges learn here what a slot and a slot range are. After this page, you can say which ranges Firecube accepts.

## The Slot And The Slot Count

A slot is one step of the time axis of a product. The cadence of the axis sets the length of the step. A cadence of 3600 seconds gives one slot for each hour. Slots are numbered from 0, and the range `[0, 100)` holds slots 0 to 99.

A plugin fixes the number of slots with one of two arguments of [`TimeAxis.grid`][firecube.plugin_sdk.TimeAxis.grid] or [`TimeAxis.observed`][firecube.plugin_sdk.TimeAxis.observed]:

| Argument | Meaning |
|---|---|
| `slot_count` | The number of slots. |
| `end_date` | The exclusive end of the axis. The count is `(end_date - epoch) // cadence_s`. |

The plugin passes at most one of them, and `end_date` must be a whole multiple of the cadence after the epoch. If the plugin passes neither, the axis has no fixed extent and the product is a serial writer. A non-Gregorian calendar always needs `slot_count`.

The chunk layout, and so the unit size, comes from `chunks=` and `shards=` of [`ZarrArraySpec`][firecube.plugin_sdk.ZarrArraySpec].

## Slot Ranges

A slot range is half-open: `[start, end)` holds the slots from `start` up to, but not including, `end`. A worker owns one slot range. Firecube accepts a range only when it covers whole stored units. A range that ends at the end of the product passes. See [Stored Units](stored-units.md).

The figure uses stored units of 100 slots. The ranges `[0, 100)` and `[100, 200)` pass. The ranges `[0, 150)` and `[150, 200)` share unit 2, so Firecube refuses them.

<figure markdown="span">
  ![Two slot range pairs over units of 100 slots. The pair 0-100 and 100-200 passes. The pair 0-150 and 150-200 is refused.](../../assets/images/firecube-slot-range-alignment-light.svg#only-light){ width="860" }
  ![Two slot range pairs over units of 100 slots. The pair 0-100 and 100-200 passes. The pair 0-150 and 150-200 is refused.](../../assets/images/firecube-slot-range-alignment-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A range that covers whole units passes. Two ranges that share a unit are refused.</figcaption>
</figure>

## Refused Slot Ranges

Firecube raises [`ConfigurationError`][firecube.plugin_sdk.ConfigurationError] for a range that splits a stored unit of an array that the workers write. It raises the error when the worker starts, before any write. A check of each later batch protects that batch only. Earlier batches of the run can already have written.

The check skips three kinds of array: engine-owned arrays, static arrays and a time coordinate that declares no `chunks`. The planner is stricter. `firecube zarr slots` sizes the ranges to fit every time unit of the group, the time coordinate included.

The example uses the test plugin `direct_zarr_capable_test_plugin` on a preallocated store. The plugin declares 1000 slots. The `data` array stores 100 slots in each unit, so the range `[0, 150)` splits the second unit:

```bash
firecube ingest direct_zarr_capable_test_plugin \
  --input-data "file://${PWD}/in" \
  --target "file://${PWD}/out/p.zarr" \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --slot-start 0 \
  --slot-end 150
```

The command exits with status 2. The last line of its output names the nearest aligned range:

```text
Error: Group 'data' chunk_shapes=[(100, 10)]; slot range [0, 150) misaligned. Suggested aligned range: [0, 200)
```

The planner refuses the same mistake in `--slot-size`. The command `firecube zarr slots --slot-size 250` exits with status 2 and prints `Error: --slot-size=250 not valid: group 'data' needs multiple of 100`.

## One-Slot Ranges

A one-slot range needs a stored unit of one slot. The layout of each array that the workers write sets the unit size. See [Use One-Slot Ranges](../../guides/plugins/configure-zarr-chunking.md#use-one-slot-ranges).

## What's Next

- **Task:** [Plan Slot Ranges](../../operations/parallel-writes/plan-slot-ranges.md) plans one range for each worker.
- **Task:** [Fix A Chunk Ownership Refusal](../../operations/parallel-writes/fix-chunk-ownership-refusal.md) causes the refusal on a local store and fixes it.
- **Task:** [Fix A Refused Slot Range](../../operations/parallel-writes/fix-refused-slot-range.md) lists each refusal message and its action.
- **Next concept:** [Stored Units](stored-units.md) explains why a range must cover whole stored units.
- **Next concept:** [Concurrent Runs](concurrent-runs.md) states which runs Firecube admits beside an unfinished run.
