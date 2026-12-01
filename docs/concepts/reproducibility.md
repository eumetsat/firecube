# Reproducibility

Users who compare two Zarr stores read this page to learn what Firecube guarantees when the same ingestion runs twice. After it, you can say when the two stores hold the same values and when they are also byte-identical.

## Question 1: Identical Values

The answer depends on what fixes the position of a value in the store. Both cases need the same input catalog and the same plugin at a pinned version.

A `DirectZarrIngestor` declares its index. The position of an item is a pure function of its coordinate and that index. Arrival order and completion order do not enter. Take the same schema at preallocation time. Two ingestions then produce value-identical and schema-identical stores. This includes the NaN and NaT positions. It holds across machines, worker counts and slot-range splits.

A `GenericZarrIngestor` declares no index. A value takes its position from the order of the appends. Firecube commits the appends in the order of the batches, whatever the worker count. The default discovery sorts the source items once. Firecube refuses an append that would insert a timestamp before the stored maximum.

For a `GenericZarrIngestor`, two ingestions give value-identical stores when the plugin yields the items in the same order. This holds across machines and worker counts. A different order can change the store or make Firecube refuse a run. The plugin owns that order. A `GenericZarrIngestor` takes no slot ranges, so a slot-range split does not apply.

To verify the result between two stores of the same product, run `firecube zarr compare`. The command exits 0 when the stores are equivalent. It exits 1 and names each mismatched array when they differ. [Compare Zarr Stores](../operations/zarr/compare.md) gives the steps and the full contract.

## Question 2: Identical Bytes

Byte-level identity needs more than Question 1. It needs a pinned environment with the same zarr-python version, the same codec pipeline and the same `zarr_write_empty_chunks` setting.

Outside those preconditions, the chunk files can differ in count and content while every value is identical. The setting `zarr_write_empty_chunks` decides whether Firecube stores a chunk that holds only the fill value.

Compare values, not bytes, unless you control all three preconditions.

## Next Steps

- **[Compare Zarr Stores](../operations/zarr/compare.md)** — run the verification command
- **[Run Parallel Zarr Writes](../operations/parallel-writes/run.md)** — plan and resume slot-range ingestion with `zarr slots`
- **[Control-Plane Spec](../reference/control-plane-spec.md)** — read the record formats behind these answers
