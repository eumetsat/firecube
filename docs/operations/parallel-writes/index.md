# Parallel Zarr Writes

This group is for operators who write one Zarr product with several `firecube ingest` workers. After you read this page, you know which page covers your task.

A parallel write splits the time axis of a `DirectZarrIngestor` product into slot ranges. One worker writes each range. Firecube refuses a range that lets two workers write one stored chunk.

## Choose A Page

| Task | Page |
|---|---|
| See the four steps of a parallel write in order. | [Run Parallel Zarr Writes](run.md) |
| Create or validate the shared schema before any worker starts. | [Preallocate A Product](preallocate.md) |
| Plan the slot ranges, choose the slot size and read the static owner. | [Plan Slot Ranges](plan-slot-ranges.md) |
| Start one worker for each range and verify the runs. | [Start And Verify Workers](start-workers.md) |
| Find the message of a refused range or a blocked plan and apply its action. | [Fix A Refused Slot Range](fix-refused-slot-range.md) |
| Cause a refusal on a local store and fix it. | [Fix A Chunk Ownership Refusal](fix-chunk-ownership-refusal.md) |

The pages run in this order: preallocate, plan, start. The tutorial needs a clone of the Firecube repository. The other pages work on your own product.

## Check The Plugin First

A parallel write needs a plugin that subclasses `DirectZarrIngestor` and declares a regular time axis. The plugin guide lists the full contract. See [Declare The Schema And Index](../../guides/plugins/direct-zarr.md).

Choose the chunk or shard shape of each array before the first run. A written array keeps its layout. See [Configure Zarr Chunking](../../guides/plugins/configure-zarr-chunking.md).

## Understand The Model

- [How Parallel Zarr Writes Stay Safe](../../concepts/output-formats/zarr/parallel-writes.md) explains why disjoint slot ranges are safe.
- [Chunk Ownership](../../concepts/output-formats/zarr/chunk-ownership.md) explains why Firecube refuses a range that splits a stored chunk.
- [Parallelism And Concurrent Runs](../../concepts/parallelism.md#concurrent-runs) explains which runs Firecube admits side by side.

## Recover A Run

A killed worker can leave a run or a claim behind. Use [Recover Runs And Claims](../chunk-manager/recover.md) to clear them.

## Next Steps

- **Task:** [Run Parallel Zarr Writes](run.md) - start with the four steps
- **Next task:** [Preallocate A Product](preallocate.md) - run the first step
- **Task:** [Slot-Based Parallelism: MTG FCI L1C](../../showcase/mtg-fci-l1c-benchmarks.ipynb) - reproduce the setup with a public plugin
