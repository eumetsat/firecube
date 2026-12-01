# Run Parallel Zarr Writes

This page is for operators who run several `DirectZarrIngestor` workers against one Zarr product. After it, you know the four steps. You can run them in order: preallocate, plan, start the workers and verify the runs.

Each worker receives a disjoint, chunk-aligned range of indexes in one group. Firecube plans the ranges and rejects a range that is not aligned. Your scheduler starts one `firecube ingest` process for each range.

<figure markdown="span">
  ![Declare the time axis, preallocate the store, plan slot ranges, then fan out ingest workers that write disjoint ranges of one Zarr product.](../../assets/images/firecube-direct-zarr-golden-path.svg){ width="900" }
  <figcaption markdown="span">The workflow at a glance: one declaration, one preallocate, one plan, N workers.</figcaption>
</figure>

## Before You Start

The plugin must:

- subclass `DirectZarrIngestor`.
- declare `index_spec(ctx)` with a regular time axis.
- implement `inspect_item(item, ctx)` to return `ItemInfo(coordinate=...)`,
  with `values=` when the schema has engine-owned arrays.
- declare the complete Zarr schema.
- map source values to deterministic indexes through the resolved index.

See the [DirectZarrIngestor guide](../../guides/plugins/direct-zarr.md#implement-the-plugin)
for the plugin contract. Use [Parallelism](../../concepts/parallelism.md) first if
you have not yet chosen a write model.

## 1. Preallocate The Product

Create or validate the shared schema before you start workers. The command is idempotent when the existing arrays match the declared schema.

```bash
firecube zarr preallocate <plugin> \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct
```

[Preallocate A Product](preallocate.md) covers an observed time axis, engine-owned arrays and `--dry-run`.

## 2. Plan Slot Ranges

Inspect a human-readable plan before you start workers. Each row holds a group and a half-open range such as `[0, 144)`.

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

[Plan Slot Ranges](plan-slot-ranges.md) covers the slot size, the limits of a large plan, resume and the static owner.

## 3. Start One Worker Per Range

Pass one planned range to each ingestion process. A worker assigned `[0, 144)` owns indexes `0` through `143`.

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option pipeline_workers=1 \
  --slot-start 0 \
  --slot-end 144 \
  --slot-group <group>
```

[Start And Verify Workers](start-workers.md) covers static arrays and the derivation of ranges from a scheduler index.

## 4. Verify Worker Runs

Inspect the runs after the workers finish. Expect a completed run for every planned range.

```bash
firecube chunks runs list \
  --target file:///data/products/my_product.zarr
```

See [Verify The Worker Runs](start-workers.md#verify-the-worker-runs) for a blocked retry.

## Chunk Ownership Refusals

Firecube refuses a slot range that splits a stored chunk or shard of an array the workers write. It raises `ConfigurationError` before the worker writes. Plan the ranges with `firecube zarr slots`, as in step 2. The page [Fix A Refused Slot Range](fix-refused-slot-range.md) lists each refusal and its action.

## Recover A Blocked Plan

If a plan or a worker refuses, find its message on [Fix A Refused Slot Range](fix-refused-slot-range.md). Use [ChunkManager Operations](../chunk-manager/index.md) for run, claim and span recovery commands.

## Next Steps

- **[Preallocate A Product](preallocate.md)** - create the shared schema
- **[Plan Slot Ranges](plan-slot-ranges.md)** - plan the ranges
- **[Start And Verify Workers](start-workers.md)** - write the ranges and verify the runs
- **[Fix A Refused Slot Range](fix-refused-slot-range.md)** - find a refusal message and its action
- **[How Parallel Zarr Writes Stay Safe](../../concepts/output-formats/zarr/parallel-writes.md)** - understand the slot safety model
- **[Slot-Based Parallelism: MTG FCI L1C](../../showcase/mtg-fci-l1c-benchmarks.ipynb)** - reproduce the setup with a public plugin
- **[Parallelism And Concurrent Runs](../../concepts/parallelism.md#concurrent-runs)** - learn which runs Firecube admits side by side
- **[CLI Reference](../../reference/cli.md)** - look up all slot and ingest flags
