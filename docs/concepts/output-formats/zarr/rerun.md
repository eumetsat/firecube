# Re-Running A Product

This page is for plugin authors and operators who run `DirectZarrIngestor` a second time on one product. After it, you know what a re-run keeps, replaces and refuses. You also know which option fits which case.

## The Two Re-Run Options

A store that holds earlier runs refuses a run that covers slots of those runs. The options `resume_existing` and `force_reingest` lift the refusal. A run with a slot window disjoint from every earlier span needs neither option.

The two options differ in one respect. A resume keeps a written slot. A forced re-ingest replaces it. If you set both options, `force_reingest` wins and the run skips nothing.

## Example: A Refused Second Run And A Resume

The example uses the test plugin `direct_zarr_capable_test_plugin`. It writes 200 slots and ignores the source directory. The first run writes all 200 slots:

```bash
firecube ingest direct_zarr_capable_test_plugin \
  --input-data file:///data/products/in \
  --target file:///data/products/p.zarr \
  --product-name direct_zarr_capable_test_product \
  --write-mode direct
```

The second run uses the same command. The store already holds a run that covers the slots, so the command exits with status 1 and prints:

```text
Error: Existing entries for product 'direct_zarr_capable_test_product' (plugin=direct_zarr_capable_test_plugin) detected. Rerun with --option resume_existing=true to continue, or --option force_reingest=true to overwrite. Use --option validate_zarr=true to inspect storage (may be slow).
```

The third run adds `--option resume_existing=true` to the same command. It exits with status 0. The earlier run covers every slot, so the run skips all 200. The run summary reports the number as `timestamps_skipped`:

```text
      "timestamps_skipped": 200,
```

With `--option force_reingest=true` in place of the resume option, the run exits with status 0 and reports `"timestamps_skipped": 0`. It writes the 200 slots again.

## Slots A Resume Keeps

A slot counts as written when an active span of a complete run covers it. A resume skips such a slot whole. It skips every array of the slot and its coordinate. It skips the slot even when the earlier run wrote only some of its arrays.

A resume does not compare the incoming values with the stored values of a skipped slot. A changed source value therefore does not reach the store. Firecube still verifies the engine-owned arrays against the target before the skip.

The run records the number of skipped slots as `timestamps_skipped`. A batch with nothing left to write ends as a no-op span.

## Slots A Resume Writes

A resume writes every slot that no complete run covers. If only a failed or abandoned run touched a slot, the resume writes it again.

In staged write mode, a resume can write only part of a stored unit that the target holds. Firecube merges the stored cells of the target into that unit, so the resume completes. The run record shows only the slots that the run wrote. [Chunk Ownership](chunk-ownership.md#staged-runs) explains the merge and its limits.

## Slots A Forced Re-Ingest Replaces

With `force_reingest`, the run replaces written slots with the incoming values. Firecube records each replacement in the [control plane](../../control-plane.md).

## Cases A Resume Refuses

A resume refuses two cases:

- In direct write mode, a slot that the plugin addresses with a negative time index. A resume cannot judge such an index. Make the plugin emit an absolute index, or use `force_reingest`.
- A store with a damaged event segment of a complete run. A resume reads which slots complete runs cover, so it cannot proceed on such a segment.

## Slot Windows And Other Active Runs

A resume can carry a slot window. With `resume_existing`, the resume guard admits a window that overlaps completed spans. With `resume_existing`, it also admits a window that equals the window of an active run.

A window that differs from the window of an active run in the same group and overlaps it raises `RangeOverlapError`. A window in another group of the product is admitted. [Concurrent Runs](../../parallelism.md#concurrent-runs) states the complete admission rule.

## Next Steps

- **Task:** [`DirectZarrIngestor` guide](../../../guides/plugins/direct-zarr.md#run-it-again) shows how to pass the options in a second run.
- **Task:** [Recover Runs And Claims](../../../operations/chunk-manager/recover.md) shows how to abandon a run that blocks a window.
- **Next concept:** [Chunk Ownership](chunk-ownership.md) explains why a staged resume merges stored units.
- **Next concept:** [Runs, Claims And Staleness](../../runs-and-claims.md) explains when an active run counts as stale.
