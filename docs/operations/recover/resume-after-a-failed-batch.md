# Resume After A Failed Batch

Use this page to run ingestion again after a run recorded `failed`. It is for operators who have read the error and fixed its cause. After this page you can keep the finished batches, replace written timestamps, and check the result.

```bash
PRODUCT_NAME="MY_PRODUCT"
```

## Before You Start

A run recorded as `failed` has stopped. You do not abandon it. Read the ingestion error and fix its cause before you retry.

If the run is `started` and its process is gone, follow [Recover Runs And Claims](../chunk-manager/recover.md) first. Clear every claim that remains.

## Choose How To Retry

| Situation | Option |
|---|---|
| A Zarr append run with `--write-mode direct` failed. Keep the written timestamps. | `--option resume_existing=true`. See [Resume Ingestion](#resume-ingestion). |
| Written timestamps also need replacement. | `--option force_reingest=true`. See [Replace Written Timestamps](#replace-written-timestamps). |
| A run with `--write-mode staged` failed. | `--option force_reingest=true` with all inputs. See [Retry A Staged Run](#retry-a-staged-run). |
| The old values must not be read while you prepare the replacement. | Delete the spans, then reingest. See [Reingest A Range](../chunk-manager/delete.md#reingest-a-range). |

## Resume Ingestion

Rerun the command with `--option resume_existing=true`. Keep the original plugin settings. Supply all the inputs that the run needs to finish. Firecube keeps the batches that succeeded:

```bash
firecube ingest <plugin> \
  --input-data file:///data/source \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --product-name "$PRODUCT_NAME" \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct \
  --option resume_existing=true
```

Keep the `--write-mode` of the first run. Firecube keeps successfully written timestamps, refills slots marked as failed, and appends new timestamps. For what a resume keeps and writes, see [Re-Running A Product](../../concepts/output-formats/zarr/rerun.md).

## Replace Written Timestamps

Use `--option force_reingest=true` instead of `resume_existing` when previously written timestamps also need replacement. Supply the new inputs for those timestamps. Firecube overwrites them in place.

## Retry A Staged Run

If a batch failed with `--write-mode staged`, rerun the original staged command with `--option force_reingest=true` and all required inputs. The failed run did not publish its staged data. Every batch must be written again.

## Check The Retry

List the runs:

```bash
firecube chunks runs list \
  --target "file:///data/products/MY_PRODUCT.zarr"
```

The new run must show `complete`. The earlier run remains `failed` in the history.

Run `zarr validate` on each affected Zarr group. Replace `data` with its group path:

```bash
firecube zarr validate \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --group data
```

Check that the JSON report has `is_valid: true` and the command exits 0. If it
exits 1, resolve the reported validation issues before using the product.

If the group is a time-indexed group, check that `arrays_checked` lists its
arrays. A report for such a group that checked no array is not valid. The
command exits 1 and `info_notes` holds this note:

```text
no array of data was checked: no time dimension found; pass --time-dim to name it
```

If you see the note, pass the time dimension of the plugin:

```bash
firecube zarr validate \
  --target "file:///data/products/MY_PRODUCT.zarr" \
  --group data \
  --time-dim time
```

Without `--time-dim`, the command finds the time dimension from the
`firecube_timestamp_state` array. A DirectZarr cube has no such array, so the
command then uses the marker of its time coordinate.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| Run ends with `status=failed` and "later batch(es) were not attempted" | Append ingestion stopped before processing all inputs. | Fix the reported error. Then retry as in [Choose How To Retry](#choose-how-to-retry). |
| Rerun refused: "spans from a failed run exist" | The retry needs an explicit choice about keeping earlier work. | Choose `resume_existing` or `force_reingest` for the original write mode. See [Choose How To Retry](#choose-how-to-retry). |
| Run records `failed` with `ClaimLostError` | Another writer replaced a claim of the run. | Find the other writer and wait until it stops. Inspect the group. Then retry. |
| Append refuses an insertion | An incoming timestamp is absent from the target but earlier than its latest timestamp. | Rebuild a new target from all required inputs in chronological order. Resume, force-reingest, and span deletion cannot enable insertion into the existing time coordinate. |

## Next Steps

- **Task:** [Recover Runs And Claims](../chunk-manager/recover.md). Free a product after a kill.
- **Task:** [Delete Spans And Reingest A Range](../chunk-manager/delete.md). Clear a range before you reingest it.
- **Next task:** [Inspect ChunkManager State](../chunk-manager/inspect.md). Check the runs after the retry.
