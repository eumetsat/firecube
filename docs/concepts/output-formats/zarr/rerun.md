# Re-Running A Product

Plugin authors and operators who run a product a second time learn here what a re-run keeps, writes and refuses. After this page, you can say which option fits which case.

## The Refusal Of A Second Run

A store that holds earlier runs refuses a run that covers the same data. Every plugin class gets this refusal. The example runs the ingest of the example plugin a second time on one target. The command is the command of the first run:

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/cube.zarr" \
  --product-name quickstart_plugin \
  --write-mode staged
```

The store already holds a run, so the command exits with status 1 and prints:

```text
Error: Existing entries for product 'quickstart_plugin' (plugin=quickstart_plugin) detected. Rerun with --option resume_existing=true to continue, or --option force_reingest=true to overwrite. Use --option validate_zarr=true to inspect storage (may be slow).
```

## The Re-Run Options

`resume_existing` continues on top of the existing product. It keeps what complete runs wrote and writes the rest. `force_reingest` writes everything that the run covers again. [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] refuses both options, because Firecube cannot replay a Parquet part.

The figure colours each slot by who wrote it. It shows what each option does to the slots.

<figure markdown="span">
  ![A strip of slots coloured by who wrote them. A resume skips the slots of a complete run. It writes the slots that only a failed or abandoned run touched, and the empty slots. A forced re-ingest writes every slot again.](../../../assets/images/firecube-rerun-slot-strip-light.svg#only-light){ width="860" }
  ![A strip of slots coloured by who wrote them. A resume skips the slots of a complete run. It writes the slots that only a failed or abandoned run touched, and the empty slots. A forced re-ingest writes every slot again.](../../../assets/images/firecube-rerun-slot-strip-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">A resume keeps the slots of complete runs. A forced re-ingest replaces every slot.</figcaption>
</figure>

The first table gives what each option keeps and writes.

| Option | Keeps | Writes |
|---|---|---|
| `resume_existing` | What complete runs wrote | The rest |
| `force_reingest` | Nothing | Everything the run covers |
| Both set | Nothing | Everything the run covers |

The second table gives the effect of each option for each plugin class.

| Plugin class | `resume_existing` | `force_reingest` | Both set |
|---|---|---|---|
| [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] | Counts timestamps. Refuses an absent timestamp below the stored maximum. | Counts timestamps. Refuses an absent timestamp below the stored maximum. | Same as `force_reingest`. |
| [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] | Counts slots. Refuses a negative time index. | Counts slots. | Same as `force_reingest`. |
| [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] | Refused | Refused | Refused |

A resume does not compare incoming values with the stored values of a kept slot. A changed source value does not reach the store.

## Slot Windows And Other Active Runs

With `resume_existing`, the resume guard admits a slot window that overlaps completed spans. It admits a window that equals the window of an unfinished run only when that run is stale. A window that overlaps an unfinished run and differs from it raises [`RangeOverlapError`][firecube.plugin_sdk.RangeOverlapError]. [Concurrent Runs](../../parallel-writes/concurrent-runs.md) states the complete admission rule.

## What's Next

- **Task:** [Declare The Schema And Index](../../../guides/plugins/direct-zarr.md#run-it-again) shows how to pass the options in a second run.
- **Task:** [Resume After A Failed Batch](../../../operations/recover/resume-after-a-failed-batch.md) retries a failed run.
- **Task:** [Abandon A Stuck Run](../../../operations/recover/abandon-a-stuck-run.md) frees a window that an unfinished run blocks.
- **Next concept:** [Concurrent Runs](../../parallel-writes/concurrent-runs.md) states which runs Firecube admits beside an unfinished run.
