# Parallelism And Concurrent Runs

Operators and authors of external orchestrators read this page to choose workers and to learn which runs Firecube starts side by side. After it, you can name the write domain of each plugin class. You can also predict whether Firecube admits a second run.

<figure markdown="span">
  ![Firecube parallelism models: pipeline workers, Parquet files, append-Zarr runs for separate products, direct-Zarr slot workers, and staged upload workers.](../assets/images/firecube-parallelism-models.svg){ width="900" }
  <figcaption markdown="span">Each model owns a different write domain. Pick workers from the output format, not from CPU count alone.</figcaption>
</figure>

## Start With Your Plugin Class

`GenericParquetIngestor` can use pipeline workers for preparation and writes. Each batch writes an independent Parquet file, so workers do not share one mutable output file. Firecube refuses a second job on a Parquet product while an earlier run of it has not ended.

`GenericZarrIngestor` can use pipeline workers for source preparation. Appends to one Zarr group are serialized. Firecube refuses a second run of the same product while an earlier run has not ended. The group that the second run targets does not matter. Run concurrent jobs only against separate products.

`DirectZarrIngestor` declares Zarr arrays and emits explicit writes to them. Slot workers can write the same Zarr group only when the plugin opts in. Each worker must own a disjoint range of whole stored units. A stored unit is a chunk, or a shard when the array is sharded. See [Chunk Ownership](output-formats/zarr/chunk-ownership.md).

Staged upload parallelism is separate. `upload_workers` controls the upload phase after the staged pipeline writes have completed.

## Worker Options

The three worker options are engine options. Each follows the naming `<stage>_workers` and controls one pipeline stage:

- `pipeline_workers` runs worker threads that prepare whole batches. The value 2 or more runs the parallel pipeline. The value 1 runs batches in sequence.
- `extract_workers` unpacks the source archives of one batch before decoding. When this option and `pipeline_workers` are both above 1, they multiply.
- `upload_workers` uploads staged output files after the pipeline completes.

The defaults are in the [`EngineConfig` reference](../reference/config.md#engineconfig). Pass an option as `--option <name>=N`. To choose a value, see [Tune Performance](../operations/tune-performance.md).

## Safe Write Domains

A write domain is the part of the product that one writer owns while it writes. Firecube records the claim on each write domain in the control plane. The safe domain depends on the output format:

- Parquet: one writer per output file path.
- `GenericZarrIngestor`: one append writer per Zarr group.
- `DirectZarrIngestor` slots: one writer per disjoint range of whole stored units.
- Tensogram packaging: one writer per `.tgm` output.

The write domain is not the rule that admits a run. Firecube admits runs per product. The next section states that rule.

For append-Zarr products, splitting the source files by date is not enough. If two jobs append to the same Zarr group, they share the group metadata.

## Concurrent Runs

Firecube decides at the start of a run whether it may run beside the unfinished runs of the same product. An unfinished run has the status `started`, or is damaged. [Runs, Claims And Staleness](runs-and-claims.md#staleness) defines a stale run.

These rules decide the outcome:

- If `force_reingest` is set, Firecube skips this check.
- If Firecube cannot read the record of a run, it refuses the new run.
- A damaged run refuses every new run, with or without a slot range.
- A run without a slot range is refused beside any unfinished run. The other run can be stale and can have a slot range.
- A run with a slot range is refused beside an unfinished run without one. A stale run without one is no obstacle.
- A run with a slot range meets each unfinished run that has a slot range. The rules below judge that pair.

A slot range is half-open: `[start, end)`. Two ranges that touch, such as `[0, 100)` and `[100, 200)`, are disjoint. Firecube admits the new run beside a run with a slot range in these cases:

- Both runs name a slot group and the groups differ. The ranges can overlap.
- The ranges are disjoint.
- The ranges are equal and `resume_existing` is set.
- `force_reingest` is set. Equal and overlapping ranges are then admitted, and the run replaces what the other run wrote.

Otherwise Firecube refuses the new run. Equal ranges without `resume_existing` raise a conflict error. Ranges that overlap and are not equal raise `RangeOverlapError`, also when `resume_existing` is set.

Every unfinished run must pass. One refusal stops the new run. A stale run with a slot range gives no exemption.

Firecube refuses a slot range from a plugin that has not opted in to slot ranges. Only `DirectZarrIngestor` can opt in. So only `DirectZarrIngestor` starts beside another unfinished run of one product, unless `force_reingest` is set.

After this check, a run with a slot range meets one more rule. Firecube refuses it when completed spans cover its range. `resume_existing` or `force_reingest` lifts that refusal. See [Re-Running A Product](output-formats/zarr/rerun.md).

A maintenance command is not a run in this sense. It takes the exclusive maintenance claim of the product. See [Exclusive Maintenance](maintenance-runs.md#the-exclusive-maintenance-claim) for the writers that this claim refuses.

## Common Mistakes

- Expecting `pipeline_workers` to make append-Zarr writes concurrent.
- Running two `GenericZarrIngestor` jobs against one product.
- Using slot flags with `GenericZarrIngestor` or `GenericParquetIngestor`.
- Raising the worker count before you check whether upload or storage is the bottleneck.
- Clearing runs or claims before you check that no writer is still active.

Firecube fails closed when it cannot prove that parallel writes are safe. Use [ChunkManager Operations](../operations/chunk-manager/index.md) for recovery commands.

## Next Steps

- **[Tune Performance](../operations/tune-performance.md)** — decide whether workers, staged mode, sharding or upload tuning helps
- **[GenericZarrIngestor](../guides/plugins/generic-zarr.md)** — implement serialized Zarr appends
- **[Parquet](output-formats/parquet.md)** — write tabular outputs with parallel batch files
- **[Run Parallel Zarr Writes](../operations/parallel-writes/run.md)** — operate `DirectZarrIngestor` slot workers
- **[Orchestration](orchestration.md)** — schedule several Firecube jobs
