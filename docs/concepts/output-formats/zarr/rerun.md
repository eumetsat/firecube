# Re-Running A Product

This page is for plugin authors and operators who run `DirectZarrIngestor` a second time on one product. After it, you know what a re-run keeps, replaces and refuses. You also know which option fits which case.

## What A Re-Run Decides

A store that holds earlier runs refuses a run that covers slots of those runs. The options `resume_existing` and `force_reingest` lift the refusal. A run with a slot window disjoint from every earlier span needs neither option.

The two options differ in one respect. A resume keeps a written slot. A forced re-ingest replaces it. If you set both options, `force_reingest` wins and the run skips nothing.

## What A Resume Keeps

A slot counts as written when an active span of a complete run covers it. A resume skips such a slot whole. It skips every array of the slot and its coordinate. It skips the slot even when the earlier run wrote only some of its arrays.

A resume does not compare the incoming values with the stored values of a skipped slot. A changed source value therefore does not reach the store. Firecube still verifies the engine-owned arrays against the target before the skip.

The run records the number of skipped slots as `timestamps_skipped`. A batch with nothing left to write ends as a no-op span.

## What A Resume Writes

A resume writes every slot that no complete run covers. If only a failed or abandoned run touched a slot, the resume writes it again.

In staged write mode, a resume can write only part of a stored unit that the target holds. Firecube merges the stored cells of the target into that unit, so the resume completes. The run record shows only the slots that the run wrote. [Chunk Ownership](chunk-ownership.md#staged-runs) explains the merge and its limits.

## What A Forced Re-Ingest Replaces

With `force_reingest`, the run replaces written slots with the incoming values. Firecube records each replacement in the [control plane](../../control-plane.md).

## What A Resume Refuses

A resume refuses two cases:

- In direct write mode, a slot that the plugin addresses with a negative time index. A resume cannot judge such an index. Make the plugin emit an absolute index, or use `force_reingest`.
- A store with a damaged event segment of a complete run. A resume reads which slots complete runs cover, so it cannot proceed on such a segment.

## Slot Windows And Other Active Runs

A resume can carry a slot window. With `resume_existing`, the resume guard admits a window that overlaps completed spans. With `resume_existing`, it also admits a window that equals the window of an active run.

A window that differs from the window of an active run in the same group and overlaps it raises `RangeOverlapError`. A window in another group of the product is admitted. [Concurrent Runs](../../parallelism.md#concurrent-runs) states the complete admission rule.

## Next Steps

- **[`DirectZarrIngestor` guide](../../../guides/plugins/direct-zarr.md#run-it-again)**: pass the options in a second run
- **[Chunk Ownership](chunk-ownership.md)**: why a staged resume merges stored units
- **[Recover Runs And Claims](../../../operations/chunk-manager/recover.md)**: abandon a run that blocks a window
- **[Runs, Claims And Staleness](../../runs-and-claims.md)**: when an active run counts as stale
