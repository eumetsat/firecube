# Abandon A Stuck Run

Operators use this task to end one run whose process is gone, before the run is stale. After it, the run is `abandoned`, its claims are free, and the next ingest runs. The examples show an ingest that a SIGKILL stopped.

## Before You Begin

- Stop the process of the run. Ask the scheduler, or use `ps` or `kubectl`.
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

To end every stale run at once, see [Recover After A Crash](recover-after-a-crash.md).

## Step 1: Find The Run

List the runs that have not ended. Copy the run id of the stuck run.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/stuck.zarr" \
      --status started
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349 started    active   1     1     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-stuck-run") }}

## Step 2: Preview The Abandon

Pass the run id to `--run-id`. Add `--dry-run` to read what the abandon does. In Python, pass `dry_run=True`. The result then has `dry_run` set to `True` and `abandoned` set to `False`.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/stuck.zarr" \
      --run-id quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349 \
      --reason "process is gone" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon run 'quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349' for product 'quickstart_plugin' (reason: process is gone)
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon", "preview-stuck-abandon") }}

## Step 3: Abandon The Run

!!! warning "A process that still writes ignores the abandon"
    Stop the process of the run before this step.

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`. The abandon releases the claims that only this run owns.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/stuck.zarr" \
      --run-id quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349 \
      --reason "process is gone" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned run quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349 for quickstart_plugin
    Released claim quickstart_plugin:zarr_append:default
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon", "abandon-stuck-run") }}

## Step 4: Verify The Run

List the runs. The run has the status `abandoned`.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/stuck.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349 abandoned  active   1     1     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-abandoned-run") }}

The abandon leaves the attempt marker of the run. The next ingest refuses until the sweep removes the marker.

## Step 5: Preview The Marker Sweep

Wait until the last heartbeat of the run is 120 seconds old. Preview the sweep with `--dry-run`. The sweep acts on every stale run of the product.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/stuck.zarr" \
      --all-stale \
      --reason "interrupted ingest" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon stale runs for quickstart_plugin:
      - quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "preview-marker-sweep") }}

## Step 6: Remove The Marker

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/stuck.zarr" \
      --all-stale \
      --reason "interrupted ingest" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned stale runs for quickstart_plugin:
      Skipped already terminal:
        - quickstart_plugin-host-dcf0f9d2e8c74d43974671e741bf1349
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "sweep-abandoned-marker") }}

## Step 7: Run The Ingest Again

Run the original command with `--option resume_existing=true`. Keep the `--write-mode` of the first run.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/stuck.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option resume_existing=true
    ```

    The command prints a JSON summary. The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "file:///tmp/firecube-docs/out/stuck.zarr",
      "files": 14,
      "bytes": 4762,
      "duration_s": 0.0051343441009521484,
      "schema_version": "v1",
      "metrics": {
    ```

=== "Python"

    {{ python_example("Product.ingest", "resume-after-abandon") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| The ingest refuses with `Non-terminal run(s) … exist for product` after the abandon | The attempt marker of the run stays until the sweep removes it. | Run steps 5 and 6. |
| `No stale runs found.` in step 5 | The last heartbeat is less than 120 seconds old. | Wait. Run step 5 again. |
| The abandon exits 1 with `could not be listed` | Firecube recorded the abandon but could not list the claims. | Fix the listing error. Run the same abandon again. |
| A `Left claim` line | More than one run can own the claim, or another writer replaced it. | Stop its writer. Then follow [Clear A Blocking Claim](clear-a-blocking-claim.md). |
| The run has the status `damaged` | Firecube cannot read the record of the run. | See [Abandon A Damaged Run](abandon-a-damaged-run.md). |

## What's Next

- **Next task:** [Resume After A Failed Batch](resume-after-a-failed-batch.md) keeps the batches that an earlier run wrote.
- **Task:** [Recover After A Crash](recover-after-a-crash.md) sweeps every stale run and claim at once.
- **Task:** [Clear A Blocking Claim](clear-a-blocking-claim.md) releases one claim that no run owns.
- **Concept:** [Staleness](../../concepts/staleness.md) explains why the marker outlives the abandon.
- **Concept:** [Runs And Claims](../../concepts/runs-and-claims.md) explains the status of a run.
