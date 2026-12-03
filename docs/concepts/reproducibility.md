# Reproducibility

If you compare two Zarr stores, you learn when one ingestion gives equal values and when it gives equal bytes.

## Question 1: Identical Values

The answer depends on what fixes the position of a value in the store. Both cases need the same input catalog and the same plugin at a pinned version.

A `DirectZarrIngestor` declares its index. The position of an item is a pure function of its coordinate and that index. Arrival order and completion order do not enter. Take the same schema at preallocation time. Two ingestions then produce value-identical and schema-identical stores. This includes the NaN and NaT positions. It holds across machines, worker counts and slot-range splits.

A `GenericZarrIngestor` declares no index. A value takes its position from the order of the appends. Firecube commits the appends in the order of the batches, whatever the worker count. The default discovery sorts the source items once. Firecube refuses an append that would insert a timestamp before the stored maximum.

For a `GenericZarrIngestor`, two ingestions give value-identical stores when the plugin yields the items in the same order. This holds across machines and worker counts. A different order can change the store or make Firecube refuse a run. The plugin owns that order. A `GenericZarrIngestor` takes no slot ranges, so a slot-range split does not apply.

To verify the result between two stores of the same product, run `firecube zarr compare`. The command exits 0 when the stores are equivalent. It exits 1 and names each mismatched array when they differ. [Compare Zarr Stores](../operations/zarr/compare.md) gives the steps and the full contract.

The example compares three stores of the test plugin `e2e_zarr`. The stores `a.zarr` and `b.zarr` come from the same ingest run twice. The store `c1.zarr` comes from that ingest with `--option pipeline_batch_size=1`, so its chunks differ. The command prints nothing when the stores are equivalent. `--strict` compares bit for bit.

```bash
firecube zarr compare file:///data/products/a.zarr file:///data/products/b.zarr
echo "exit code: $?"
firecube zarr compare --strict file:///data/products/a.zarr file:///data/products/b.zarr
echo "exit code: $?"
firecube zarr compare file:///data/products/a.zarr file:///data/products/c1.zarr
echo "exit code: $?"
```

The first two commands print nothing and exit with 0. The third command prints a warning on stderr. Only the layout differs, so the values are equivalent and the exit code is 0.

```text
exit code: 0
exit code: 0
WARNING: layout differences only (chunks/codecs differ, values equivalent). Use separate encoding options to realign.
array default/firecube_timestamp_state: chunks (3,) != (1,)
array default/temperature: chunks (3, 2, 3) != (1, 2, 3)
array default/timestamp: chunks (3,) != (1,)
exit code: 0
```

## Question 2: Identical Bytes

Byte-level identity needs more than Question 1. It needs a pinned environment with the same zarr-python version, the same codec pipeline and the same `zarr_write_empty_chunks` setting.

Outside those preconditions, the chunk files can differ in count and content while every value is identical. The setting `zarr_write_empty_chunks` decides whether Firecube stores a chunk that holds only the fill value.

!!! note "Limits"
    Compare values, not bytes, unless you control all three preconditions.

## Next Steps

- **Task:** [Compare Zarr Stores](../operations/zarr/compare.md) runs the verification command.
- **Task:** [Run Parallel Zarr Writes](../operations/parallel-writes/run.md) plans and resumes slot-range ingestion with `zarr slots`.
- **Reference:** [Control-Plane Spec](../reference/control-plane-spec.md) lists the record formats behind these answers.
