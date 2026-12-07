# How Parallel Writes Stay Safe

Plugin authors and operators who consider several worker processes for one Zarr group learn here what makes the writes safe. After this page, you can say which part of the work Firecube does.

Parallel writes are an optional capability of [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. Several worker processes write one Zarr group. Each worker owns a disjoint range of slots. Firecube creates the complete indexed extent before the workers start, so a worker needs no shared append cursor.

A normal run of the plugin stays serial. The run becomes parallel when the plugin declares the index and each process starts with an assigned range.

The figure shows three workers. Each worker owns one half-open range of slots, and every range boundary falls on a stored-unit boundary.

<figure markdown="span">
  ![Parallel Zarr workers write disjoint slot ranges that cover whole stored units into one Zarr group.](../../assets/images/firecube-parallel-zarr-slots-light.svg#only-light){ width="820" }
  ![Parallel Zarr workers write disjoint slot ranges that cover whole stored units into one Zarr group.](../../assets/images/firecube-parallel-zarr-slots-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">Each worker owns a half-open range of slots. No two workers share a stored unit.</figcaption>
</figure>

## The Four Conditions

Four conditions make the writes safe. The table names who provides each condition and the page that explains it.

| Condition | Provided by | Explained in |
|---|---|---|
| Every worker owns a disjoint range of slots. A write outside the range fails before Firecube applies it. | Firecube plans the ranges with `firecube zarr slots` and checks each range. | [Slots](slots.md) |
| Every range covers whole stored units. | Firecube refuses a range that splits a stored unit. | [Stored Units](stored-units.md) |
| Every worker agrees on the slot of each value. | The plugin declares one fixed index. Firecube stores it as the resolved index. | [The Resolved Index](../output-formats/zarr/resolved-index.md) |
| A new run starts beside an unfinished run only when the ranges allow it. | Firecube checks each run when it starts. | [Concurrent Runs](concurrent-runs.md) |

A worker that declares a different index than the resolved index refuses to write.

## A Plan Of Slot Ranges

The example plans the ranges for the test plugin `direct_zarr_capable_test_plugin`. The plugin declares 1000 slots and stores 100 slots in each chunk of the `data` array. The command runs after `firecube zarr preallocate` created the extent:

```bash
firecube zarr slots direct_zarr_capable_test_plugin \
  --target "file://${PWD}/out/p.zarr" \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --format table
```

The plan holds 10 ranges. Each range starts where the previous one ends and covers one whole chunk. The columns are tab-separated:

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

A scheduler passes one row to each worker as `--slot-start` and `--slot-end`. The command skips ranges that completed runs already cover. The option `--no-resume` plans the full extent.

## The Plugin And The Scheduler

The plugin provides three things in addition to the normal schema and write-intent contract of [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]:

- The fixed global indexed extent of each writable group.
- One deterministic mapping from coordinate values to integer indexes.
- Write intents inside the range of the worker.

Every worker must use the same mapping. Keep the global extent and the schema fixed for the whole parallel run. The guide [Declare The Schema And Index](../../guides/plugins/direct-zarr.md#implement-the-plugin) lists the public hooks.

An external scheduler starts and supervises the worker processes and passes one range to each.

!!! note "Limits"
    Parallel writes belong to [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor]. Appends of [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] take turns on one Zarr group. See [Write Domains](write-domains.md).

## What's Next

- **Task:** [Run Parallel Zarr Writes](../../operations/parallel-writes/run.md) preallocates, plans, starts and recovers workers.
- **Task:** [Declare The Schema And Index](../../guides/plugins/direct-zarr.md#implement-the-plugin) implements the index contract and the write-intent hooks.
- **Next concept:** [Write Domains](write-domains.md) states what one writer owns.
- **Next concept:** [Slots](slots.md) defines a slot and a slot range.
- **Reference:** [Benchmarks](../../reference/benchmarks.md#same-group-slot-scaling) reports one measured slot-scaling workload.
