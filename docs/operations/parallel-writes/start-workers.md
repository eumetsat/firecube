# Start And Verify Workers

Operators use `firecube ingest` to write the ranges of a plan, one worker for each range. After this page, you can start workers, write static arrays once, derive ranges from an index and verify the runs.

## Prerequisites

Preallocate the product and plan the ranges first. See [Preallocate A Product](preallocate.md) and [Plan Slot Ranges](plan-slot-ranges.md).

## Start One Worker For Each Range

Scale this workflow by starting more slot-assigned processes. Each process owns one range, whatever its `pipeline_workers` value. Firecube does not require `pipeline_workers=1`. The default is 1, and the commands on this page set it explicitly. The batches of one process share the schema claim of its run. To raise the value, see [Tune Performance](../tune-performance.md).

Pass one planned range to each ingestion process:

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

A worker assigned `[0, 144)` owns indexes `0` through `143`. For a single-group plugin, you can omit `--slot-group`.

## Write Static Arrays Once

Static arrays do not move with the time axis, so by default every worker rewrites them. To restrict them to one worker, add two flags to every worker command. Use the `static_owner` value from the plan. See [Read The Static Owner](plan-slot-ranges.md#read-the-static-owner).

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option pipeline_workers=1 \
  --slot-start 144 \
  --slot-end 288 \
  --suppress-static-emission-for-non-owner \
  --static-owner-slot-start 0
```

The worker whose `--slot-start` equals `--static-owner-slot-start` writes the static arrays and stamps their markers. Every other worker skips them and logs one warning per skipped write. `static_owner` holds one value per group. If the owners differ between groups, give each worker run a single `--slot-group`.

## Derive Ranges From A Scheduler Index

An indexed scheduler can assign ranges without constructing the slot flags. Set the task index and the slot size for each process:

```bash
export JOB_COMPLETION_INDEX="0"
export FIRECUBE_SLOT_SIZE="144"

firecube ingest <plugin> \
  --input-data file:///data/source \
  --target file:///data/products/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option pipeline_workers=1 \
  --slot-group <group>
```

Task index `0` owns `[0, 144)`, index `1` owns `[144, 288)`, and so on. Explicit `--slot-start` and `--slot-end` values take precedence over `FIRECUBE_SLOT_START` and `FIRECUBE_SLOT_END`. Those variables take precedence over `JOB_COMPLETION_INDEX` with `FIRECUBE_SLOT_SIZE` or `--slot-size`.

## Verify The Worker Runs

Inspect the runs after the workers finish:

```bash
firecube chunks runs list \
  --target file:///data/products/my_product.zarr
```

Expect a completed run for every planned range. If a retry remains blocked, use [ChunkManager Operations](../chunk-manager/index.md) to inspect the claims of the product.

## Failure Recovery

If a worker refuses a range, find its message in [Fix A Refused Slot Range](fix-refused-slot-range.md#refusals-of-a-worker). If a killed worker leaves a run or a claim behind, see [Recover Runs And Claims](../chunk-manager/recover.md).

## Next Steps

- **Task:** [Fix A Refused Slot Range](fix-refused-slot-range.md) - find a refusal message and its action
- **Task:** [Run Parallel Zarr Writes](run.md) - see the four steps in order
- **Concept:** [Parallelism And Concurrent Runs](../../concepts/parallelism.md#concurrent-runs) - learn which runs Firecube admits side by side
- **Reference:** [CLI Reference](../../reference/cli.md) - look up all slot and ingest flags
