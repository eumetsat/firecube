# Delete Spans And Reingest A Range

Use this page to delete the data that a span wrote and to write a range again. It is for operators who retry a failed range or replace written data. To delete tracked records, see [Delete Records And Data](delete-data-and-records.md).

```bash
PRODUCT_NAME="MY_PRODUCT"
```

## Before You Start

Follow the [Preflight](delete-data-and-records.md#preflight) of the record deletion. The storage setup, the scope and the marker check hold for `chunks delete-span` too.

`chunks delete-span` takes `--target` and no `--all-products`.

## Delete Storage Chunks From Spans

Use `delete-span` to delete the data a span wrote. On a cube with a
timestamp-state array, as written by `GenericZarrIngestor`, it fills the span's
time steps with NaN and marks them deleted (state=2). On other cubes it deletes
the span's chunk keys.

Preview:

```bash
firecube chunks delete-span \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id docs-span-run \
  --dry-run
```

Expected output on a cube with a timestamp-state array:

```text
DRY RUN: would NaN-fill 1 spans and delete 0 chunk keys from storage
```

Delete:

```bash
firecube chunks delete-span \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id docs-span-run \
  --yes-i-really-mean-it
```

Expected output on a cube with a timestamp-state array:

```text
NaN-filled 1 spans and deleted 0 chunk keys from storage
```

On other cubes the output counts the deleted chunk keys instead, for example
`Deleted 1 chunk keys from storage across 1 spans`.

Arrays without the span's time dimension, such as static coordinate bounds
(`lat_bnds`, `lon_bnds`), are not touched. The command lists them under
`Warnings`. The command exits 1 when it reports `Errors`.

When chunk keys are deleted, use `--force` only when you intentionally want to
delete spans that are not time-chunk aligned:

```bash
firecube chunks delete-span \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id docs-span-run \
  --force \
  --yes-i-really-mean-it
```

### Spans That Share A Chunk

A forced delete can remove a chunk that another active span also covers. That other span is a collateral span.

A dry run warns for each collateral span:

```text
WARNING: force-deleting <span key> will also destroy <collateral span>
```

A real run refuses without `--yes-i-really-mean-it`. The error names the collateral spans and exits 1.

A collateral span keeps the slots that lie outside the removed chunks. The delete replaces a collateral span whole only when all its slots lay in removed chunks.

### When The Payload Change Fails

Firecube judges a failed payload change for each span. The delete records nothing for a span whose payload removal fails. It records nothing for the collateral spans of that span either. The command exits 1 and lists the failure under `Errors`.

One command can select several spans. A span whose payload removal succeeded stays deleted, and its record goes, even when another span fails. The output then counts the successful spans and ends with the errors:

```text
Deleted 1 chunk keys from storage across 1 spans
Errors: 1
```

The record of each failed span stays in the output of `chunks list`, even if the command removed some of its chunk keys. Before you rerun the delete or reingest, read the counts and list the remaining records:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr"
```

Fix the cause and run the delete again for the remaining spans. A key that is already absent does not fail the rerun.

## Reingest A Range

Two approaches are available. Choose based on whether the old values may stay
readable until the replacement is written.

**Delete then reingest**: clears the old values first. Use this when they must
not be read again, for example while replacement data is still being prepared.

Find the spans that cover the data time range. Each record's `meta` holds its
`run_id` and `batch_id`:

```bash
firecube chunks list \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --time-range 2024-03-01T00:00:00:2024-03-01T23:59:59 \
  --format json
```

Clear each span, then ingest its source data again:

```bash
firecube chunks delete-span \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id <run-id> \
  --batch-id <batch-id> \
  --dry-run

firecube chunks delete-span \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --run-id <run-id> \
  --batch-id <batch-id> \
  --yes-i-really-mean-it
```

Expected output:

```text
NaN-filled 1 spans and deleted 0 chunk keys from storage
```

```bash
firecube ingest <plugin> \
  --input-data file:///data/source/2024-03-01 \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name "$PRODUCT_NAME" \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option force_reingest=true
```

On a cube with a timestamp-state array, as written by `GenericZarrIngestor`,
`delete-span` fills the span's time steps with NaN and marks them deleted
(state=2); the ingest writes them again at the same timestamps. On other cubes
it deletes chunk keys instead, as in
[Delete Storage Chunks From Spans](#delete-storage-chunks-from-spans).

A span matches by its original batch window, and clearing it clears every time
step it still covers, so supply the source data for all of them.

**Reingest in place**: overwrites overlapping timestamps
in-place (region overwrite) and appends any new tail timestamps. No separate
delete step is required.

```bash
firecube ingest <plugin> \
  --input-data "file://$PWD/replacement-data" \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name "$PRODUCT_NAME" \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option force_reingest=true
```

Reingesting in place refuses insert attempts (timestamps that would land in the middle of
existing data), incoming or existing duplicates, and NaT values. State=2
(deleted) and state=3 (failed_batch) slots are refilled.

To choose between a resume and a force reingest after a failed run, see [Recover From A Failed Batch](recover-failed-batch.md).

A cleanup or a reingest needs no rebuild. The ledger records each change, and a writer writes the [checkpoint](compact.md) at every 10th entry. To write it at once, run `firecube chunks compact rebuild`.

## A Marker Blocks The Deletion

A refused delete prints text that begins `Cannot run <operation> for product <product>:`. The text names each blocking claim and each run that holds a marker.

If the marker belongs to an abandoned, ended or stale run, the text names the stale sweep. Run the sweep after you verify that no writer is active:

```bash
firecube chunks runs abandon \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --all-stale \
  --reason "cleanup before delete" \
  --yes-i-really-mean-it
```

The sweep removes a marker only when its heartbeat is stale and its claims are retired. See [Runs, Claims And Staleness](../../concepts/runs-and-claims.md#staleness). Do not delete a marker by hand. To preview the sweep, see [Post-Crash Recovery](post-crash-recovery.md).

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Span is not aligned | It does not map cleanly to Zarr time chunks. | Use `--force` only if expanded deletion is acceptable. |
| `does not contain expected time dimension` | The cube uses a custom time dimension that older span records do not capture. | Re-run with `--time-dim <name>` matching the cube layout. |
| `explicit time dimension ... contradicts` | `--time-dim` disagrees with the span record or cube metadata. | Drop `--time-dim`, or fix the span records if they are wrong. |
| Active claim blocks deletion | Another writer owns a write domain. | Use [Recover Runs And Claims](recover.md) before deletion. |
| `Cannot run ... for product ...` names a run that holds a marker | An attempt marker exists. An abandon by run id leaves the marker. | Follow [A Marker Blocks The Deletion](#a-marker-blocks-the-deletion). |
| `chunks delete-span` exits 1 and lists `Errors` for a payload failure | The delete recorded nothing for each failed span. Other selected spans can stay deleted. | List the remaining records with `chunks list`. Fix the cause and run the command again. |

## Next Steps

- **Task:** [Delete Records And Data](delete-data-and-records.md). Delete tracked records and storage objects.
- **Task:** [Inspect ChunkManager State](inspect.md). Find records before deletion.
- **Task:** [Recover Runs And Claims](recover.md). Clear active runs or claims that block deletion.
- **Next task:** [Checkpoint](compact.md). Write the checkpoint at once after cleanup.
