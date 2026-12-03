# Retries And Recovery

If you operate an orchestrator job, you learn what a retry keeps, what it replaces and which refusals to expect.

## The Orchestrator Decides, Firecube Checks

External retries are normal. The external orchestrator decides whether to start another command after a failure. Firecube reads the [control plane](../control-plane.md) before it writes. A retry therefore does not overwrite or overlap product state by accident.

Firecube fails closed. It refuses the retry when an unfinished run blocks it or when the requested work conflicts with earlier records. The commands to inspect the product and to retry are in [Resume After A Failed Batch](../../operations/chunk-manager/recover-failed-batch.md#resume-ingestion). The commands to free a stuck run or claim are in [Recover Runs And Claims](../../operations/chunk-manager/recover.md).

The example reads three files from `srcrt`. The third file is not a NetCDF file, so its batch fails. The option `pipeline_batch_size=1` gives each file its own batch. The shell function `ingest` runs one ingest and prints its exit code. The example runs it three times: with the bad file, after the repair, and with `resume_existing=true`.

```bash
ingest() {
  firecube ingest e2e_zarr \
    --input-data file:///data/products/srcrt \
    --target file:///data/products/rt.zarr \
    --product-name e2e_zarr \
    --write-mode direct \
    --option pipeline_batch_size=1 "$@" > result.json 2> job.log
  echo "exit code: $?"
}

ingest
tail -n 1 job.log

cp src/day2.nc srcrt/day2.nc
ingest
tail -n 1 job.log

ingest --option resume_existing=true
grep -E '"(files_processed|timestamps_skipped|batches_failed)"' result.json
```

The first run fails and leaves two succeeded spans in the store. Firecube refuses the second run, although the file is repaired. The third run succeeds and reports `timestamps_skipped` as 2.

Firecube refuses a plain rerun only if the store holds active spans of a failed run. Those spans must match the plugin and overlap the time window of the new run. A failed run that wrote no span leaves nothing to refuse. A plain rerun then starts a new run.

```text
exit code: 1
Error: Pipeline run 'e2e_zarr-host-8b28d264fb314b0abb439b6ee62cb819' had 1 failed batch(es): Unable to synchronously open file (file signature not found). Run recorded as status=failed. Recovery: resolve the batch error above before retrying. For compatible Zarr inputs, --option resume_existing=true skips present timestamps and refills failed slots; --option force_reingest=true overwrites existing timestamps. Neither option can insert absent timestamps before the stored maximum or bypass schema validation.
exit code: 1
Error: Pipeline run 'e2e_zarr-host-8b28d264fb314b0abb439b6ee62cb819' left 2 succeeded span(s) in the store (batches: e2e_zarr_batch_0001, e2e_zarr_batch_0000). A plain re-run is refused while spans from a failed run exist. Re-run with --option resume_existing=true to keep the succeeded batches, or --option force_reingest=true to redo them.
exit code: 0
      "batches_failed": 0,
      "files_processed": 3,
      "timestamps_skipped": 2,
```

## A Retry Is A New Run

Firecube assigns the identifier of every run. The identifier has the form `<plugin>-<host>-<32 hex digits>`. A retry starts a new run with a new identifier. The failed run keeps its identifier and stays `failed` in the history.

A command line cannot set the identifier. `--option run_id=...` fails with `Unknown option 'run_id'`. A run with a slot window adds the suffix `__slot=<start>-<end>` to its identifier.

To tie Firecube runs to the jobs of the orchestrator, set `KFP_RUN_ID`. See [Run Correlation](../observability/traces.md#run-correlation).

## Resume And Force Behaviour

The options `resume_existing` and `force_reingest` make the intent of a retry explicit. Their effect depends on the plugin class:

- **`GenericParquetIngestor`:** Neither option works. Firecube refuses a target that holds data or an earlier run. Write each retry to a new target.
- **`GenericZarrIngestor`:** `resume_existing` skips the timestamps that the store holds and refills failed slots. `force_reingest` overwrites existing timestamps. Neither option inserts a timestamp earlier than the stored maximum. Neither bypasses schema validation.
- **`DirectZarrIngestor`:** `resume_existing` skips the slots that complete runs cover. Firecube writes the slots of a failed run again, even if that run wrote them. `force_reingest` replaces every slot and skips nothing. If you set both options, `force_reingest` wins. See [Re-Running A Product](../output-formats/zarr/rerun.md).

A failed staged run needs `force_reingest` and all inputs. Use force or deletion workflows only when the operation page tells you. They are recovery actions, not generic retry flags.

## An Unfinished Run Blocks A Retry

A run that recorded `failed` has ended, so it does not count as unfinished. Its spans can still make Firecube refuse a plain rerun of the same slice. Set `resume_existing` or `force_reingest` for that case.

A killed process leaves a run that stays `started`. Firecube treats the run as unfinished until someone abandons it or the stale sweep retires it. An abandon alone does not lift the refusal. The stale sweep must also remove the tombstone of the attempt marker. See [An Interrupted Ingest](../runs-and-claims.md#an-interrupted-ingest).

A retry without a slot window is refused beside any unfinished run. A stale run does not lift this refusal. The option `resume_existing` does not lift it either. Only a run with a slot window is admitted beside a stale run without one.

See [Concurrent Runs](../parallelism.md#concurrent-runs) for every case, including the option `force_reingest`. See [Runs, Claims And Staleness](../runs-and-claims.md#staleness) for the meaning of stale.

## Next Steps

- **Task:** [Resume After A Failed Batch](../../operations/chunk-manager/recover-failed-batch.md) retries a failed run.
- **Task:** [Recover Runs And Claims](../../operations/chunk-manager/recover.md) frees a stuck run or stale claim.
- **Task:** [Inspect ChunkManager State](../../operations/chunk-manager/inspect.md) lists runs, claims, spans and the checkpoint.
- **Next concept:** [Parallelism And Concurrent Runs](../parallelism.md) states which runs Firecube admits side by side.
- **Task:** [Run In Production](../../operations/run-in-production.md) sets reliable production defaults.
