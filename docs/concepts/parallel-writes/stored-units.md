# Stored Units

Plugin authors and operators who plan parallel slot ranges learn here what a stored unit is. After this page, you can say why two writers of one unit lose data and how a staged run avoids the loss.

## The Stored Unit

A stored unit is the object that Zarr stores for part of an array. It is a chunk, or a shard when the array is sharded. Other pages of this section use the term as this page defines it.

For example, take an unsharded array with a time chunk of 100. One unit then holds 100 time slots. Slots 0 to 99 share one unit, and slots 100 to 199 share the next. If the array is sharded, the shard sets the unit size instead.

The figure shows a time axis of 1000 slots cut into units of 100 slots. Each box is one stored unit with its slots.

<figure markdown="span">
  ![A time axis of 1000 slots in 10 stored units of 100 slots each.](../../assets/images/firecube-stored-unit-grid-light.svg#only-light){ width="860" }
  ![A time axis of 1000 slots in 10 stored units of 100 slots each.](../../assets/images/firecube-stored-unit-grid-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">One stored unit holds the slots of one chunk, or of one shard when the array is sharded.</figcaption>
</figure>

## Two Writers Of One Unit

Zarr writes one slot by reading the whole unit, changing the slot in memory and writing the whole unit back. Two workers can write different slots of one unit. If both read before either writes, each holds a copy without the slots of the other. The worker that writes last erases the slots of the first.

The figure shows an array of 12 slots in three units of 4 slots. Worker C has slots 0 to 5. Worker D has slots 6 to 11. The ranges do not overlap, yet both workers touch unit 2.

<figure markdown="span">
  ![Two workers read unit 2, then write it back. The second write erases the slots of the first.](../../assets/images/firecube-lost-update-light.svg#only-light){ width="860" }
  ![Two workers read unit 2, then write it back. The second write erases the slots of the first.](../../assets/images/firecube-lost-update-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">Both workers read unit 2 before either writes. The write of D erases the slots 4 and 5 of C.</figcaption>
</figure>

Firecube accepts worker A with slots 0 to 3 and worker B with slots 4 to 11. Their ranges end on unit boundaries. See [Slots](slots.md) for the check that refuses a range that splits a unit.

## Staged Runs

A staged run promotes whole units. A promotion replaces the whole object of a unit. Cells that the run did not write would reset to the fill value.

Firecube prevents the reset for a run that is not a slot window. Before the coverage check, it reads the stored object of each partly written unit once. It writes the stored cells into the workspace cells that the run did not write. It then promotes the merged unit with a conditional put. The put replaces the object if the object existed at the read. The put creates the object if it did not.

A merged unit that is entirely fill is stored as an object, even when the array does not keep empty chunks. A later direct write of fill to that unit erases the object, unless `zarr_write_empty_chunks` is on for the array. The coverage and the spans show only the slots that the run wrote.

A slot window never merges, because concurrent workers would share the unit. Before the first batch, Firecube refuses a window that splits a unit. It also refuses a window whose source does not fill a unit. [Fix A Refused Slot Range](../../operations/parallel-writes/fix-refused-slot-range.md) lists each message and its fix.

With `--write-mode direct`, a run can update part of a unit without a merge.

### Units That Stay Refused

Firecube refuses the promotion of a partly written unit that it cannot merge safely. A unit stays unmerged in these cases:

- The run attempted a strided write into the unit.
- The storage driver offers no conditional write.
- The unit decodes to more than 1 GiB.
- The target array encodes its units in another layout than the workspace array.
- The target object of the unit has no array document.
- The target array reaches into the unit past the extent of the workspace.

!!! note "Limits"
    - If the target object changed after the merge read, Firecube refuses the promotion and names the key.
    - If a later merged unit conflicts, earlier merged units can stay published.
    - On an `s3` target, the store checks the put. On a local target, the put excludes only writers that take the guard file `.firecube-claims.lock`. A plain Zarr chunk write is not excluded.

On a local target the put leaves the guard file in the directory of each merged unit. A snapshot, a release inventory and an archive skip it.

## What's Next

- **Task:** [Fix A Refused Slot Range](../../operations/parallel-writes/fix-refused-slot-range.md) lists each refusal message and its action.
- **Task:** [Run Parallel Zarr Writes](../../operations/parallel-writes/run.md) plans ranges and starts workers for a product.
- **Next concept:** [Slots](slots.md) defines a slot range and the check that refuses a split unit.
- **Next concept:** [The Unit Write Buffer](../output-formats/zarr/unit-write-buffer.md) writes each complete unit once.
