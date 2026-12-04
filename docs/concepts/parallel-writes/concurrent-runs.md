# Concurrent Runs

Operators who start several jobs on one product learn here when Firecube admits a new run beside an unfinished run. After this page, you can predict a refusal before you start the job.

Firecube decides at the start of a run whether the run can go beside the unfinished runs of the same product. A run is unfinished when its status is `started` or `damaged`. [Staleness](../staleness.md) defines a stale run.

The figure shows the decision for one unfinished run. Follow the chain from the new run to its outcome.

<figure markdown="span">
  ![A decision chain for a new run beside an unfinished run. Overlapping slot ranges and runs without a range are refused. Disjoint ranges are admitted.](../../assets/images/firecube-concurrent-runs-admission-light.svg#only-light){ width="860" }
  ![A decision chain for a new run beside an unfinished run. Overlapping slot ranges and runs without a range are refused. Disjoint ranges are admitted.](../../assets/images/firecube-concurrent-runs-admission-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">How Firecube judges a new run against each unfinished run of one product. A stale unfinished run without a slot range is no obstacle to a new run that has one.</figcaption>
</figure>

## The Admission Rules

Firecube judges the new run against each unfinished run in turn. These rules decide the outcome:

- If `force_reingest` is set, Firecube skips these rules.
- If Firecube cannot read the record of a run, it refuses the new run.
- A damaged run refuses every new run, with or without a slot range.
- A run without a slot range is refused beside any unfinished run. The other run can be stale and can have a slot range.
- A run with a slot range is refused beside an unfinished run without one. A stale run without one is no obstacle.
- A run with a slot range meets each unfinished run that has a slot range. The rules in the next section judge that pair.
- Every unfinished run must pass. One refusal stops the new run.

The example starts a second ingest of the example plugin while the first ingest has not ended. The first process is suspended, so its run keeps the status `started`. The second run has no slot range, so Firecube refuses it:

```text
Error: Non-terminal run(s) [quickstart_plugin-host-9e06a7a0c2c84b8f99d0ab20ad33ba41] exist for product 'quickstart_plugin'. Abandon them first:
  firecube chunks runs abandon --target file:///tmp/firecube-docs/out/cube.zarr --run-id quickstart_plugin-host-9e06a7a0c2c84b8f99d0ab20ad33ba41 --reason "<reason>" --yes-i-really-mean-it
Abandoning the run also releases the write claims it alone owns.
```

The refusal names the abandon command. Run it only when the first process has stopped. See [Recover After A Crash](../../operations/recover/recover-after-a-crash.md).

## Slot Ranges

A slot range is half-open: `[start, end)`. Two ranges that touch, such as `[0, 100)` and `[100, 200)`, are disjoint.

Firecube admits a run with a slot range beside a run with a slot range in these cases:

- Both runs name a slot group and the groups differ. The ranges can overlap.
- The ranges are disjoint.
- The ranges are equal and `resume_existing` is set.
- `force_reingest` is set. Firecube then admits equal and overlapping ranges, and the new run replaces what the other run wrote.

In every other case Firecube refuses the new run. Equal ranges without `resume_existing` raise a conflict error. Ranges that overlap and differ raise [`RangeOverlapError`][firecube.plugin_sdk.RangeOverlapError], also when `resume_existing` is set.

## Plugins That Accept A Slot Range

Only [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] can opt in to slot ranges. Firecube refuses a slot range from any other plugin. So only that plugin class starts beside another unfinished run of one product, unless `force_reingest` is set.

## Completed Spans

A run with a slot range meets one more rule after the admission rules. Firecube refuses the run when completed spans cover its range. `resume_existing` or `force_reingest` lifts that refusal. See [Re-Running A Product](../output-formats/zarr/rerun.md).

## Maintenance Commands

A maintenance command is not a run in this sense. It takes the exclusive maintenance claim of the product. See [Exclusive Maintenance](../maintenance-runs.md#the-exclusive-maintenance-claim) for the writers that this claim refuses.

!!! note "Limits"
    Firecube cannot prove that a process is dead. It judges a run by the age of its last sign of life. A paused process can look stale.

## What's Next

- **Task:** [Recover After A Crash](../../operations/recover/recover-after-a-crash.md) clears the unfinished runs that block a product.
- **Task:** [Start And Verify Workers](../../operations/parallel-writes/start-workers.md) starts one worker for each planned range.
- **Next concept:** [Write Domains](write-domains.md) explains what one writer owns.
- **Next concept:** [Re-Running A Product](../output-formats/zarr/rerun.md) explains what a second run keeps, replaces and refuses.
- **Reference:** [`EngineConfig`][firecube.plugin_sdk.EngineConfig] lists the defaults of the worker options.
