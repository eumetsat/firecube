# How Parallel Zarr Writes Stay Safe

This page is for plugin authors and operators who consider several processes for one Zarr group. After it, you know what makes such writes safe and what the plugin must provide. You also know which part of the work Firecube does.

Parallel Zarr writes are an optional capability of `DirectZarrIngestor`. Several worker processes write one Zarr group. Each worker owns a disjoint range of the indexed dimension of the product.

The model needs a fixed global layout and a deterministic index placement. It is not a separate plugin class. It does not apply to `GenericZarrIngestor` appends.

<figure markdown="span">
  ![Parallel Zarr workers write disjoint slot ranges that cover whole stored units into one Zarr group.](../../../assets/images/firecube-parallel-zarr-slots.svg){ width="820" }
  <figcaption markdown="span">Each worker owns a half-open index range. Range boundaries fall on stored-unit boundaries, so workers do not share a stored unit.</figcaption>
</figure>

## How This Removes The Append Bottleneck

An append writer finds the next position from the current group length. Concurrent appenders must therefore take turns. Slot workers avoid the shared cursor.

Firecube creates the complete indexed extent first. The [direct write model](direct-region.md) explains how the declared [time axis](time-axes.md) makes that possible. The slot planner then produces disjoint ranges that cover whole stored units of every time-indexed array. An external scheduler passes one range to each ingest process. Firecube validates each range before it writes.

A normal `DirectZarrIngestor` run stays serial. It becomes parallel only if the plugin declares the index spec and the processes start with assigned ranges.

## Example: A Plan Of Disjoint Slot Ranges

The example uses the test plugin `direct_zarr_capable_test_plugin`. It declares 1000 slots and stores 100 slots in each chunk of the `data` array. First, `firecube zarr preallocate` creates the complete extent. Then `firecube zarr slots` prints the ranges for the workers:

```bash
firecube zarr preallocate direct_zarr_capable_test_plugin \
  --target file:///data/products/p.zarr \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct

firecube zarr slots direct_zarr_capable_test_plugin \
  --target file:///data/products/p.zarr \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --format table
```

The plan holds 10 ranges. Each range starts where the previous one ends, and each covers one whole chunk. A scheduler passes one row to each worker as `--slot-start` and `--slot-end`. The table is tab-separated:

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

## Why Slots Are Needed

Concurrent writes are safe only when two workers cannot change the same stored unit. Firecube expresses that ownership as half-open slot ranges. A worker owns its start index and every index up to, but not including, its end index.

The same slot plan applies to every time-indexed array of the group. An intent outside the assigned range of the worker fails before Firecube applies the write.

## Why Ranges Cover Whole Stored Units

Two ranges that are disjoint at the index level can still share a stored unit. Firecube therefore requires every range to cover whole stored units of every array that the workers write. [Chunk Ownership](chunk-ownership.md#stored-units) defines the stored unit and shows what a shared unit loses.

## Plugin Requirements

A plugin must provide these things, in addition to the normal `DirectZarrIngestor` schema and write-intent contract:

- The fixed global indexed extent for each writable group.
- One deterministic mapping from coordinate values to integer indexes.
- Write intents that stay inside the assigned range of the worker.

Every worker must use the same mapping. The global extent and the schema must stay fixed for the whole parallel run. Firecube does not support a change of the schema during the run. The [`DirectZarrIngestor` guide](../../../guides/plugins/direct-zarr.md#implement-the-plugin) lists the public hooks.

## Coordination By Firecube

Firecube creates or validates the shared schema and plans the ranges. It rejects unsafe boundaries and validates the emitted intents. It records the claims of the workers and the completed coverage. Resume-aware planning can exclude ranges that are already complete.

An external scheduler still starts and supervises the worker processes. Firecube coordinates their storage ownership. It does not replace the scheduler.

## Which Runs Firecube Admits

Firecube admits a second run of a product beside an active run only if both are slot-range runs, unless `force_reingest` is set. [Concurrent Runs](../../parallelism.md#concurrent-runs) states the complete rule.

## The Index That Parallel Writes Depend On

Workers agree on slot positions through the resolved index. Firecube stores it as a record in the product. A worker that declares a different index refuses to write. [The Resolved Index](resolved-index.md) explains the record.

## Next Steps

- **Task:** [Run Parallel Zarr Writes](../../../operations/parallel-writes/run.md) shows how to preallocate, plan, start and recover workers.
- **Task:** [`DirectZarrIngestor` Guide](../../../guides/plugins/direct-zarr.md#implement-the-plugin) shows how to implement the index contract and the write-intent hooks.
- **Next concept:** [Chunk Ownership](chunk-ownership.md) explains why a range must cover whole stored units.
- **Next concept:** [Parallelism](../../parallelism.md) compares concurrency across Firecube output formats.
- **Reference:** [Benchmarks](../../benchmarks.md#same-group-slot-scaling) reports one measured slot-scaling workload.
