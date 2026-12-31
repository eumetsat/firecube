# Concurrent Runs

Operators who start several jobs on one product learn here when Firecube admits a new run beside an unfinished run. After this page, you can predict a refusal before you start the job.

Firecube decides at the start of a run whether the run can go beside the unfinished runs of the same product. A run is unfinished when its status is `started` or `damaged`. [Staleness](../staleness.md) defines a stale run.

The figure shows a new run that sets neither `force_reingest` nor `resume_existing`. The rules below add what the options change.

<figure markdown="span">
  ![A decision chain for a new run beside an unfinished run. Overlapping slot ranges and runs without a range are refused. Disjoint ranges are admitted.](../../assets/images/firecube-concurrent-runs-admission-light.svg#only-light){ width="860" }
  ![A decision chain for a new run beside an unfinished run. Overlapping slot ranges and runs without a range are refused. Disjoint ranges are admitted.](../../assets/images/firecube-concurrent-runs-admission-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">How Firecube judges a new run against each unfinished run of one product. A stale unfinished run without a slot range is no obstacle to a new run that has one.</figcaption>
</figure>

## The Admission Rules

Firecube judges the new run against each unfinished run in turn. These rules decide the outcome:

- If Firecube cannot read the record of a run, it refuses the new run.
- A damaged run refuses every new run, also when `force_reingest` is set.
- If `force_reingest` is set, Firecube skips each stale run. A live run whose scope meets the scope of the new run still refuses it.
- A run without a slot range is refused beside any unfinished run, also under `resume_existing`.
- A run with a slot range is refused beside an unfinished run without one. A stale run without one is no obstacle.
- A run with a slot range meets each unfinished run that has one. The next section judges that pair.
- Every unfinished run must pass. One refusal stops the new run.

A second ingest without a slot range meets a first run with the status `started`. Firecube refuses it:

```text
Error: Non-terminal run(s) [quickstart_plugin-host-9e06a7a0c2c84b8f99d0ab20ad33ba41] exist for product 'quickstart_plugin'. Abandon them first:
  firecube chunks runs abandon --target file:///tmp/firecube-docs/out/cube.zarr --run-id quickstart_plugin-host-9e06a7a0c2c84b8f99d0ab20ad33ba41 --reason "<reason>" --yes-i-really-mean-it
Abandoning the run also releases the write claims it alone owns.
```

Run the abandon command only after the first process stops. See [Recover After A Crash](../../operations/recover/recover-after-a-crash.md).

## Slot Ranges

A slot range is half-open: `[start, end)`. Two ranges that touch, such as `[0, 100)` and `[100, 200)`, are disjoint.

Firecube admits a run with a slot range beside a run with a slot range in these cases:

- Both runs name a slot group and the groups differ. The ranges can overlap.
- The ranges are disjoint.
- The ranges are equal, `resume_existing` is set and the other run is stale.
- The other run is stale and `force_reingest` is set.

In every other case Firecube refuses the new run. Ranges that overlap and differ raise [`RangeOverlapError`][firecube.plugin_sdk.RangeOverlapError], also when `resume_existing` is set. Under `force_reingest` or `resume_existing`, the refusal of a live run names the run and the time its marker turns stale. It names `firecube chunks runs abandon --target "<uri>" --all-stale --reason "<reason>" --yes-i-really-mean-it`. Without an option, the refusal names the abandon command of the run.

## Starts At The Same Time

Firecube admits runs that start together one at a time. A start holds the admission claim of the product while it compares the unfinished runs.

A start retries a held claim while the claim keeps changing hands. It gives up with exit 1 when the claim is stale. It gives up when one holder keeps it over 120 s.

A start killed while it holds the claim blocks the other starts until the claim is stale. Then `firecube chunks claims clear --target "<uri>" --all-stale --yes-i-really-mean-it` clears it.

## Preallocate Beside A Run

`zarr preallocate` exits 2 in these cases:

- The preallocate materializes regular axes, and the other run has no slot range.
- The other run has a slot range, and its window touches a coordinate chunk that the preallocate materializes.
- The other run writes a group whose engine-owned arrays the preallocate writes whole.
- The preallocate touches no coordinate chunk and writes no engine-owned arrays. A product whose only time axis is irregular is such a case. Any unfinished run refuses it, stale or not.

## Plugins That Accept A Slot Range

Only [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] can opt in to slot ranges. Firecube refuses a slot range from any other plugin.

## Completed Spans

A run with a slot range meets one more rule. Firecube refuses the run when completed spans cover its range, unless `resume_existing` or `force_reingest` is set. See [Re-Running A Product](../output-formats/zarr/rerun.md).

## Maintenance Commands

A maintenance command is not a run. It takes the [exclusive maintenance claim](../maintenance-runs.md#the-exclusive-maintenance-claim) of the product.

!!! note "Limits"
    A preallocate does not compare the irregular groups of a product that also has regular groups. Stop the live writers of such a group before you preallocate.

    Firecube cannot prove that a process is dead. It judges a run by the age of its last sign of life. A paused process can look stale.

## What's Next

- **Task:** [Recover After A Crash](../../operations/recover/recover-after-a-crash.md) clears the unfinished runs that block a product.
- **Task:** [Start And Verify Workers](../../operations/parallel-writes/start-workers.md) starts one worker per range.
- **Next concept:** [Write Domains](write-domains.md) explains what one writer owns.
- **Next concept:** [Re-Running A Product](../output-formats/zarr/rerun.md) explains what a second run keeps, replaces and refuses.
- **Reference:** [`EngineConfig`][firecube.plugin_sdk.EngineConfig] lists the defaults of the worker options.
