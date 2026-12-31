# Resume After A Failed Batch

Operators use this task to run an ingest again after a run recorded `failed`. After it, the batches that succeeded stay in the product, and the new run writes the rest. The examples show a run whose second batch failed on a damaged source file.

## Before You Begin

- Read the error of the failed run. Fix its cause, such as the damaged source file.
- Keep the options of the first run, including `--write-mode`.
- Supply all the inputs that the run needs to finish.
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

A run with the status `failed` ended. Do not abandon it. If the run has the status `started`, see [Abandon A Stuck Run](abandon-a-stuck-run.md). To replace timestamps that earlier runs wrote, or to retry a staged run, see [Re-Running A Product](../../concepts/output-formats/zarr/rerun.md).

## Step 1: Find The Failed Run

List the runs with the status `failed`.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/failed.zarr" \
      --status failed
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-9fc63f20805d41ff87ae556f64856104 failed     active   2     4     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-failed-run") }}

## Step 2: Resume The Ingest

Run the original command with `--option resume_existing=true`. Firecube keeps the timestamps that the failed run wrote and writes the others.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/batches" \
      --target "file://${PWD}/out/failed.zarr" \
      --product-name quickstart_plugin \
      --write-mode direct \
      --option pipeline_batch_size=2 \
      --option resume_existing=true
    ```

    The command prints a JSON summary. The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "/tmp/firecube-docs/out/failed.zarr",
      "files": null,
      "bytes": null,
      "duration_s": null,
      "schema_version": "v1",
      "metrics": {
    ```

=== "Python"

    {{ python_example("Product.ingest", "resume-after-failed-batch") }}

## Step 3: Verify The New Run

List the runs. The new run has the status `complete`. The column `Skipped` counts the timestamps that the new run kept. The earlier run stays `failed` in the history.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/failed.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    quickstart_plugin-host-0cc4a625286146448e5897f4ff333bc7 complete   active   2     4      2      
    quickstart_plugin-host-9fc63f20805d41ff87ae556f64856104 failed     active   2     4      0      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-resumed-runs") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The ingest refuses with `A plain re-run is refused while spans from a failed run exist.` (exit 1) | The command has neither `resume_existing` nor `force_reingest`. | Add `--option resume_existing=true`. |
| The new run ends `failed` again | A source file still holds the error, or a new error occurred. | Read the error. Fix the cause. Run step 2 again. |
| The ingest refuses with `Non-terminal run(s) … exist for product` | A `started` or `damaged` run blocks the product. A `started` run blocks `resume_existing` and a plain retry, also when its marker is stale. `force_reingest` skips it once the marker is stale. A `damaged` run blocks every option. | See [Abandon A Stuck Run](abandon-a-stuck-run.md) or [Abandon A Damaged Run](abandon-a-damaged-run.md). |

## What's Next

- **Next task:** [Recover After A Crash](recover-after-a-crash.md) frees a product after a crash.
- **Task:** [Abandon A Stuck Run](abandon-a-stuck-run.md) ends a run that has the status `started`.
- **Concept:** [Re-Running A Product](../../concepts/output-formats/zarr/rerun.md) explains the options of a repeated run.
- **Concept:** [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md) explains why an unfinished run blocks a new run.
