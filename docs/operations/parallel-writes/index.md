# Parallel Zarr Writes

Operators use this group to write one Zarr product with several `firecube ingest` workers. After this page, you know which page covers your task.

A parallel write splits the time axis of a [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] product into slot ranges. One worker writes each range. Firecube refuses a range that lets two workers write one stored unit.

## Task Order

1. [Preallocate A Product](preallocate.md) creates the shared schema before any worker starts.
2. [Plan Slot Ranges](plan-slot-ranges.md) gives each worker one range.
3. [Start And Verify Workers](start-workers.md) writes the ranges and verifies the runs.

## Choose A Page

| Page | Use it to |
|---|---|
| [Write Static Arrays Once](write-static-arrays-once.md) | Make one worker write static arrays such as latitude and longitude grids. |
| [Derive Slot Ranges From A Scheduler Index](derive-slot-ranges-from-a-scheduler-index.md) | Let each task of an indexed scheduler derive its own range. |
| [Fix A Refused Slot Range](fix-refused-slot-range.md) | Find the message of a refused range or plan and apply its action. |
| [Fix A Chunk Ownership Refusal](fix-chunk-ownership-refusal.md) | Cause a refusal on a local store and fix it. |
| [Run Parallel Zarr Writes](run.md) | Run all four steps on a scratch product. |

## Plugin Requirements

A parallel write needs a plugin that subclasses [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] and declares a regular time axis. The plugin guide lists the full contract. See [Declare The Schema And Index](../../guides/plugins/direct-zarr.md#implement-the-plugin).

Choose the chunk or shard shape of each array before the first run. A written array keeps its layout. See [Configure Zarr Chunking](../../guides/plugins/configure-zarr-chunking.md).

## Rules For Parallel Jobs

- Run each job of a [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] against its own product. Appends to one Zarr group run in sequence.
- Pass slot flags only to a plugin that subclasses [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor].
- Measure the bottleneck before you raise a worker count. See [Measure A Slow Run](../tune-performance/measure-a-slow-run.md).
- Verify that no writer is active before you clear a run or a claim. See [Recover After A Crash](../recover/recover-after-a-crash.md).

## What's Next

- **Next task:** [Preallocate A Product](preallocate.md) runs the first step.
- **Concept:** [How Parallel Writes Stay Safe](../../concepts/parallel-writes/index.md) explains why disjoint slot ranges are safe.
- **Concept:** [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md) states which runs Firecube admits side by side.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every slot and ingest flag.
