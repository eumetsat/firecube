# Reingest A Range

Operators use this task to replace the data of a time range with new source data. After it, the product holds the new values for the range. A forced ingest overwrites the stored time steps in place. The optional step 2 clears them first.

## Before You Begin

- Stop every writer of the product. The command refuses while a run holds an attempt marker. See [Attempt Markers](../../concepts/runs-and-claims.md#attempt-markers).
- Keep the source data of every time step that the range covers. A cleared span clears all of its time steps.
- If the product is on S3, make the storage credentials available to the command.

The examples run in the directory of the learning path. The product is `out/scratch.zarr`, a scratch copy. This command writes it:

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/out/scratch.zarr" \
  --product-name quickstart_plugin \
  --write-mode direct
```

## Step 1: Find The Spans Of The Range

List the spans whose data time overlaps the range. The field `meta` of a record holds its `batch_id`.

=== "CLI"

    ```bash
    firecube chunks list \
      --target "file://${PWD}/out/scratch.zarr" \
      --time-range 2024-07-01T00:00:00:2024-07-01T23:59:59 \
      --format json
    ```

    ```text
    [
      {
        "product": "quickstart_plugin",
        "key": "span_quickstart_plugin-host-3f2eaf81fcff4675a2006a798f36df8b_quickstart_plugin_batch_0000_default",
        "type": "span",
        "size": 0,
        "size_mb": 0.0,
        "timestamp": 1796382270.5857446,
        "datetime": "2026-12-04T12:04:30.585745",
        "manifest": "file:///tmp/firecube-docs/out/scratch.zarr/.firecube",
        "meta": {
          "plugin": "quickstart_plugin",
          "run_id": "quickstart_plugin-host-3f2eaf81fcff4675a2006a798f36df8b",
          "time_min": "2024-07-01T00:00:00",
          "time_max": "2024-07-01T18:00:00",
          "group": "default",
          "batch_id": "quickstart_plugin_batch_0000"
        }
      }
    ]
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-range") }}

## Step 2: Clear The Spans

If readers must not see the old values while you prepare the new data, clear each span. Skip this step when the old values can stay readable. Preview the clearing first. See [Delete The Data Of A Span](delete-the-data-of-a-span.md#step-2-preview-the-deletion).

=== "CLI"

    ```bash
    firecube chunks delete-span \
      --target "file://${PWD}/out/scratch.zarr" \
      --batch-id quickstart_plugin_batch_0000 \
      --yes-i-really-mean-it
    ```

    ```text
    NaN-filled 1 spans and deleted 0 chunk keys from storage
    ```

=== "Python"

    {{ python_example("ProductChunks.delete_span", "run") }}

## Step 3: Ingest The Range Again

!!! warning "A forced ingest overwrites stored time steps"
    Pass source data that holds every time step of the cleared span.

Add `--option force_reingest=true` to the ingest. The command refuses without it.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/scratch.zarr" \
      --product-name quickstart_plugin \
      --write-mode direct \
      --option force_reingest=true
    ```

    The command prints a JSON summary. The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "/tmp/firecube-docs/out/scratch.zarr",
      "files": null,
      "bytes": null,
      "duration_s": null,
      "schema_version": "v1",
      "metrics": {
    ```

=== "Python"

    {{ python_example("Product.ingest", "reingest") }}

## Step 4: Verify The Result

List the records of the product. The new span is active.

=== "CLI"

    ```bash
    firecube chunks list --target "file://${PWD}/out/scratch.zarr"
    ```

    ```text
    Product           Key                                                          Type   Size (MB)  Date                Meta                                    
    -------------------------------------------------------------------------------------------------------------------------------------------------------------
    quickstart_plugin span_quickstart_plugin-host-cefb7ecdb32f4fab9dcd2cb74bb4d... span   0.0        2026-12-04 12:04:32 {"plugin":"quickstart_plugin","run_id...

    Summary: 1 chunks, 0.0 MB total
    ```

=== "Python"

    {{ python_example("ProductRecords.list_spans", "list-reingested") }}

Read the data. The state 1 marks a time step that is present.

```bash
python -c "
import xarray as xr

ds = xr.open_zarr(\"out/scratch.zarr\", group=\"default\", consolidated=False)
print(ds[\"temperature_c\"].isel(latitude=0, longitude=0).values.tolist())
print(ds[\"firecube_timestamp_state\"].values.tolist())
"
```

```text
[19.4, 22.8, 27.3, 24.1]
[1, 1, 1, 1]
```

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Existing entries for product 'quickstart_plugin' (plugin=quickstart_plugin) detected` (exit 1) | The ingest lacks a re-run option. | Add `--option force_reingest=true`. To continue a run instead, see [Re-Running A Product](../../concepts/output-formats/zarr/rerun.md). |
| `Cannot run delete_spans for product …: run(s) hold an attempt marker` (exit 1) | A run that has not ended holds a marker. | Run the command that the message prints, after you stop the writer. See [Recover After A Crash](../recover/recover-after-a-crash.md). |
| The ingest refuses and names a live run (exit 1) | A run that has not ended and whose scope meets the ingest has a fresh marker. `force_reingest` skips only a stale run. | Stop the writer. Run the complete `firecube chunks runs abandon` command that the refusal prints. Then ingest again. |

For the refusals of the clearing, see [Delete The Data Of A Span](delete-the-data-of-a-span.md#failure-recovery).

## What's Next

- **Next task:** [Rebuild The Checkpoint](../recover/rebuild-the-checkpoint.md) writes the checkpoint at once after a cleanup.
- **Task:** [Delete The Data Of A Span](delete-the-data-of-a-span.md) clears a span without a new ingest.
- **Task:** [Resume After A Failed Batch](../recover/resume-after-a-failed-batch.md) chooses between a resume and a forced re-ingest after a failed run.
- **Concept:** [Re-Running A Product](../../concepts/output-formats/zarr/rerun.md) explains what each re-run option keeps and writes.
