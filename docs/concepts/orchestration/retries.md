# Retries And Recovery

Operators and authors of orchestrator jobs read this page to learn what Firecube does when an external orchestrator starts a command again after a failure. After it, you can say what a retry keeps, what it replaces and which refusals to expect.

## The Orchestrator Decides, Firecube Checks

External retries are normal. The external orchestrator decides whether to start another command after a failure. Firecube reads the [control plane](../control-plane.md) before it writes. A retry therefore does not overwrite or overlap product state by accident.

Firecube fails closed. It refuses the retry when an unfinished run blocks it or when the requested work conflicts with earlier records. The commands to inspect the product and to retry are in [Resume After A Failed Batch](../../operations/chunk-manager/recover-failed-batch.md#resume-ingestion). The commands to free a stuck run or claim are in [Recover Runs And Claims](../../operations/chunk-manager/recover.md).

## A Retry Is A New Run

Firecube assigns the identifier of every run. The identifier has the form `<plugin>-<host>-<32 hex digits>`. A retry starts a new run with a new identifier. The failed run keeps its identifier and stays `failed` in the history.

A command line cannot set the identifier. `--option run_id=...` fails with `Unknown option 'run_id'`. A run with a slot window adds the suffix `__slot=<start>-<end>` to its identifier.

To tie Firecube runs to the jobs of the orchestrator, set `KFP_RUN_ID`. See [Run Correlation](../observability/traces.md#run-correlation).

## What A Resume Keeps And What A Force Replaces

The options `resume_existing` and `force_reingest` make the intent of a retry explicit. Their effect depends on the plugin class:

- **`GenericParquetIngestor`:** Neither option works. Firecube refuses a target that holds data or an earlier run. Write each retry to a new target.
- **`GenericZarrIngestor`:** `resume_existing` skips the timestamps that the store holds and refills failed slots. `force_reingest` overwrites existing timestamps. Neither option inserts a timestamp earlier than the stored maximum. Neither bypasses schema validation.
- **`DirectZarrIngestor`:** `resume_existing` skips the slots that complete runs cover. Firecube writes the slots of a failed run again, even if that run wrote them. `force_reingest` replaces every slot and skips nothing. If you set both options, `force_reingest` wins. See [Re-Running A Product](../output-formats/zarr/rerun.md).

A failed staged run needs `force_reingest` and all inputs. Use force or deletion workflows only when the operation page tells you. They are recovery actions, not generic retry flags.

## An Unfinished Run Blocks A Retry

A run that recorded `failed` has ended, so it does not count as unfinished. Its spans can still make Firecube refuse a plain rerun of the same slice. Set `resume_existing` or `force_reingest` for that case.

A killed process leaves a run that stays `started`. Firecube treats the run as unfinished until someone abandons it or the stale sweep retires it. An abandon alone does not lift the refusal, because the stale sweep must also remove the tombstone of the attempt marker. See [An Interrupted Ingest](../runs-and-claims.md#an-interrupted-ingest).

A retry without a slot window is refused beside any unfinished run. A stale run does not lift this refusal. The option `resume_existing` does not lift it either. Only a run with a slot window is admitted beside a stale run without one.

See [Concurrent Runs](../parallelism.md#concurrent-runs) for every case, including the option `force_reingest`. See [Runs, Claims And Staleness](../runs-and-claims.md#staleness) for the meaning of stale.

## Next Steps

- **[Resume After A Failed Batch](../../operations/chunk-manager/recover-failed-batch.md)** — retry a failed run
- **[Recover Runs And Claims](../../operations/chunk-manager/recover.md)** — recover a stuck run or stale claim
- **[Inspect ChunkManager State](../../operations/chunk-manager/inspect.md)** — inspect runs, claims, spans or the checkpoint
- **[Enable Observability](../../operations/enable-observability.md)** — connect metrics, logs and traces to external orchestrator jobs
- **[Run In Production](../../operations/run-in-production.md)** — choose reliable production defaults
