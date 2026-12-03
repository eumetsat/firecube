# Preallocate A Product

Operators use `firecube zarr preallocate` to create or validate the shared schema of a Zarr product before workers start. After this page, you can preallocate a product, materialize an observed time axis and preview the resolved index.

## Prerequisites

Meet the [shared prerequisites](run.md#before-you-start). Run this step once, before any worker starts.

## Preallocate The Product

```bash
firecube zarr preallocate <plugin> \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct
```

The command is idempotent when the existing arrays match the declared schema. It fails when their shape, data type or chunk layout differs.

## Materialize An Observed Time Axis

If the plugin declares a `TimeAxis.observed` axis, the coordinate values come from the source data. The declaration does not hold them. Materialize them before you start workers. Pass `--input-data` and the slot window to the same command:

```bash
firecube zarr preallocate <plugin> \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --input-data file:///data/source \
  --slot-start 0 \
  --slot-end 432
```

A worker refuses to write into a slot whose coordinate is unmaterialized. A skipped window therefore gives a loud error for each slot. It never misplaces data silently.

`TimeAxis.grid` and `TimeAxis.explicit` axes are filled from the declaration alone. Skip this section for them.

## Preallocate A Plugin With Engine-Owned Arrays

If the plugin has engine-owned arrays, run the command with `--input-data` for the whole product. Omit the slot flags. Finish the preallocation before you start workers.

- If the preallocation stops, run it again before ingest.
- If new source slots arrive, preallocate them before ingest.

## Preview The Resolved Index

Add `--dry-run` to inspect the resolved index. The command writes no file and no control-plane record.

```bash
firecube zarr preallocate <plugin> \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --dry-run
```

The output is the JSON format of `firecube zarr index show -f json`. The command creates no Zarr array, no claim file and no index record.

## Failure Recovery

For the messages `engine-owned arrays [...] are not materialized` and a schema mismatch, see [Fix A Refused Slot Range](fix-refused-slot-range.md#refusals-of-a-worker).

## Next Steps

- **Next task:** [Plan Slot Ranges](plan-slot-ranges.md) - plan the ranges of the preallocated product
- **Task:** [Run Parallel Zarr Writes](run.md) - see the four steps in order
- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) - find a refusal message and its action
