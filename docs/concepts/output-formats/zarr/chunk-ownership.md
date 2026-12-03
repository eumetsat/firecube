# Chunk Ownership

This page is for plugin authors and operators who plan parallel slot ranges. After it, you know what a slot and a stored unit are. You also know why two writers of one unit lose data and when Firecube refuses a slot range.

## Slots

A slot is one step of the time axis of a product. The cadence of the axis sets the length of the step. For example, a cadence of 3600 seconds gives one slot for each hour. Slots are numbered from 0. A slot range such as `[0, 100)` holds slots 0 to 99.

A plugin declares how many slots the axis has with `slot_count` or `end_date` of `TimeAxis.grid(...)` or `TimeAxis.observed(...)`. It passes at most one of them. With `end_date`, Firecube computes the count as `(end_date - epoch) // cadence_s`. The `end_date` must align with the cadence.

If the plugin passes neither, the axis has no fixed extent. This is allowed for a Gregorian calendar. A non-Gregorian calendar requires `slot_count` and rejects `end_date`.

Both options set how many slots the axis has. Neither option sets the chunk layout. The unit size comes from `chunks=` and `shards=` in `ZarrArraySpec`. An end date therefore does not give one-slot ranges. See [Index types](../../../reference/index-specification.md#index-types).

## Stored Units

A stored unit is the object that Zarr stores for part of an array. It is a chunk, or a shard when the array is sharded. Other pages of this section use the term as this page defines it.

For example, take an unsharded array with a time chunk of 100. One unit then holds 100 time slots. Slots 0 to 99 share one unit, and slots 100 to 199 share the next. If the array is sharded, the shard sets the unit size instead.

```mermaid
flowchart LR
  subgraph AX["Time axis: one slot for each cadence step, left to right"]
    direction LR
    n1["`Unit 1
slots 0-99`"]:::c ~~~ n2["`Unit 2
slots 100-199`"]:::c ~~~ n3["`Units 3 to 10
slots 200-999`"]:::c
  end
  classDef c fill:#f7fbff,stroke:#4f8bd6,stroke-width:2px,color:#1f2933
  classDef d fill:#fbfbfd,stroke:#6b7280,stroke-width:2px,stroke-dasharray:5 3,color:#1f2933
  classDef lost fill:#ffedd5,stroke:#ff7043,stroke-width:2px,stroke-dasharray:2 2,color:#1f2933
```

## Why Two Writers Of One Unit Lose Data

Zarr writes one slot by reading the whole unit, changing the slot in memory, and writing the whole unit back. Two workers can write different slots of one unit. If both read before either writes, each holds a copy without the slots of the other. The worker that writes last erases the slots of the first.

The example diagram shows an array of 12 time slots in three units of 4 slots. Worker C has slots 0-5. Worker D has slots 6-11. The two ranges do not overlap, yet both touch unit 2.

```mermaid
flowchart LR
  subgraph U2["Unit 2: slots 4-7"]
    direction LR
    r1["`C reads
unit 2`"]:::c --> r2["`D reads
unit 2`"]:::d --> w1["`C writes
slots 4-5`"]:::c --> w2["`D writes
slots 6-7 from
its old copy`"]:::d --> lost["`Slots 4-5
erased`"]:::lost
  end
  classDef c fill:#f7fbff,stroke:#4f8bd6,stroke-width:2px,color:#1f2933
  classDef d fill:#fbfbfd,stroke:#6b7280,stroke-width:2px,stroke-dasharray:5 3,color:#1f2933
  classDef lost fill:#ffedd5,stroke:#ff7043,stroke-width:2px,stroke-dasharray:2 2,color:#1f2933
  style U2 fill:#ffedd5,stroke:#ff7043,stroke-width:2px,color:#1f2933
```

Firecube accepts worker A with slots 0-3 and worker B with slots 4-11. Their ranges end on unit boundaries.

## Refused Slot Ranges

Firecube refuses a slot range that splits a unit of an array that the workers write. It raises `ConfigurationError` before the worker writes. A range that covers whole units passes. A range that ends at the end of the product passes.

The diagram below uses units of 100 slots. The ranges `[0, 100)` and `[100, 200)` pass. The ranges `[0, 150)` and `[150, 200)` share unit 2, so Firecube refuses them.

```mermaid
flowchart TB
  subgraph OK["Accepted: each range covers whole units"]
    direction LR
    a1["`Range [0, 100)
all of unit 1`"]:::c ~~~ a2["`Range [100, 200)
all of unit 2`"]:::c
  end
  subgraph NO["Refused: two ranges share unit 2"]
    direction LR
    b1["`Range [0, 150)
unit 1 and half of unit 2`"]:::c ~~~ b2["`Range [150, 200)
other half of unit 2`"]:::d
  end
  OK ~~~ NO
  classDef c fill:#f7fbff,stroke:#4f8bd6,stroke-width:2px,color:#1f2933
  classDef d fill:#fbfbfd,stroke:#6b7280,stroke-width:2px,stroke-dasharray:5 3,color:#1f2933
  classDef lost fill:#ffedd5,stroke:#ff7043,stroke-width:2px,stroke-dasharray:2 2,color:#1f2933
  style NO fill:#ffedd5,stroke:#ff7043,stroke-width:2px,color:#1f2933
```

When a worker starts, the refusal leaves the product data unchanged. A refusal in a later batch protects that batch only. Earlier batches of the run can already have written.

The refusal does not check three kinds of array: the time coordinate, engine-owned arrays and static arrays. The planner is stricter than the refusal. If the time coordinate declares chunks, `firecube zarr slots` sizes the ranges to fit them.

`firecube zarr slots` plans ranges that fit the stored layout. To see a refusal and fix it, follow [Fix A Chunk Ownership Refusal](../../../operations/parallel-writes/fix-chunk-ownership-refusal.md).

### Example: A Refused Range And A Refused Slot Size

The example uses the test plugin `direct_zarr_capable_test_plugin` on a preallocated store. The plugin declares 1000 slots. The `data` array stores 100 slots in each unit. A worker that starts with the range `[0, 150)` splits the second unit:

```bash
firecube ingest direct_zarr_capable_test_plugin \
  --input-data file:///data/products/in \
  --target file:///data/products/p.zarr \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --slot-start 0 \
  --slot-end 150
```

The command exits with status 2 before it writes. Its last line names the nearest aligned range:

```text
Error: Group 'data' chunk_shapes=[(100, 10)]; slot range [0, 150) misaligned. Suggested aligned range: [0, 200)
```

The planner refuses the same mistake in `--slot-size`. The command exits with status 2:

```bash
firecube zarr slots direct_zarr_capable_test_plugin \
  --target file:///data/products/p.zarr \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct \
  --slot-size 250
```

```text
Error: --slot-size=250 not valid: group 'data' needs multiple of 100
```

## Staged Runs

A staged run promotes whole units. A promotion replaces the whole object of a unit. A unit that holds cells the run did not write would therefore reset those cells to the fill value.

Firecube prevents this for a run that is not a slot window. Before it checks coverage, it reads the stored object of each partly written unit once. It writes the stored cells into the workspace cells that the run did not write. It then promotes the merged unit with a conditional put. The put replaces the object if the object existed at the read. The put creates the object if it did not. The spans, the coverage and the run record show only the slots that the run wrote.

!!! note "Limits"
    - If the target object changed after the merge read, Firecube refuses the promotion and names the key.
    - If a later merged unit conflicts, earlier merged units can stay published.
    - On an `s3` target, the store checks the put. On a local target, the put excludes only writers that take the guard file `.firecube-claims.lock`. A plain Zarr chunk write is not excluded.

On a local target the put leaves the guard file in the directory of each merged unit. Snapshot, release, archive and rechunk skip it.

A merged unit that is entirely fill is stored as an object, even when the array does not keep empty chunks. A later direct write of fill to that unit erases the object, unless `zarr_write_empty_chunks` is on for the array. Copied releases and full ZIP archives preserve this object. A rechunk omits the object from its output product. If the unit holds a NaN with other bits than the NaN fill, the rechunk keeps the object to preserve those bits.

Firecube keeps the refusal where a merge is not safe:

- A strided write.
- A storage driver without conditional writes.
- A unit above the merge size bound of 1 GiB.
- A target array with another encoding than the workspace array.
- A unit whose target object has no array document.
- A clipped unit that the target outgrew.

A slot window never merges, because concurrent workers would share the unit. Before the first batch, Firecube refuses a window that splits a unit. It also refuses a window whose source does not fill a unit. [Fix A Refused Slot Range](../../../operations/parallel-writes/fix-refused-slot-range.md) lists each message and its fix.

With `--write-mode direct`, a run can update part of a unit without a merge.

## One-Slot Ranges

A one-slot range needs a unit of one slot. The unit size comes from the layout of each array that the workers write. Firecube never changes the layout of an existing array. The plugin guide shows how to declare a layout that allows one-slot ranges. See [Use One-Slot Ranges](../../../guides/plugins/configure-zarr-chunking.md#use-one-slot-ranges).

## Next Steps

- **Task:** [Fix A Chunk Ownership Refusal](../../../operations/parallel-writes/fix-chunk-ownership-refusal.md) causes the refusal on a local store and fixes it with planned ranges.
- **Task:** [Fix A Refused Slot Range](../../../operations/parallel-writes/fix-refused-slot-range.md) lists each refusal message and its action.
- **Task:** [Run Parallel Zarr Writes](../../../operations/parallel-writes/run.md) plans ranges and starts workers for your own product.
- **Next concept:** [How Parallel Zarr Writes Stay Safe](parallel-writes.md) explains the slot safety model that chunk ownership supports.
