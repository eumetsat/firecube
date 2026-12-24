# Recover After A Crash

Operators use this task to free a product after a crash, an eviction or a SIGKILL. After it, the product has no stale run and no stale claim, and the next ingest runs. Use it when an ingest refuses with `Non-terminal run(s) … exist for product`. The examples show a product whose ingest a SIGKILL stopped.

## Before You Begin

- Stop every writer of the product. Ask the scheduler, or use `ps` or `kubectl`.
- Wait 120 seconds after the crash. A run is stale 120 seconds after its last heartbeat. See [Staleness](../../concepts/staleness.md).
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

If Ctrl-C (exit 130) or SIGTERM (exit 143) stopped the ingest, skip this page. Firecube recorded the run as `failed` and removed its marker. Run the original command with `--option resume_existing=true`. A hard kill, such as SIGKILL, needs this page.

To recover one killed maintenance command, see [Recover After A Killed Maintenance Command](recover-after-a-killed-maintenance-command.md).

## Step 1: Find The Stuck State

List the runs that have not ended, then the write claims of the product.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/crash.zarr" \
      --status started
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd started    stale    1     1     
    ```

    ```bash
    firecube chunks claims list \
      --target "file://${PWD}/out/crash.zarr"
    ```

    ```text
    Product                  State    Owner                    Domain
    --------------------------------------------------------------------------------------------
    quickstart_plugin        stale    quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd:default quickstart_plugin:zarr_append:default
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-started-runs") }}

    {{ python_example("ProductRecords.held_claims", "list-held-claims-after-crash") }}

The column `State` reads `stale` when the sweep can act. If it reads `active`, wait and list again. The filter `--status started` does not list a damaged run. Abandon each damaged run by its id. See [Abandon A Damaged Run](abandon-a-damaged-run.md).

If both lists are empty, the product is clean. Go to step 5.

## Step 2: Preview The Sweep

Add `--dry-run` to see which runs the sweep abandons and which claims it releases.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/crash.zarr" \
      --all-stale \
      --reason "cluster-crash" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon stale runs for quickstart_plugin:
      - quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd
      Would release claim quickstart_plugin:zarr_append:default
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "preview-crash-sweep") }}

The output must match the runs and claims of step 1. A run that is missing is not stale yet. A line `Would leave claim` names a claim that the sweep keeps. See the failure table.

## Step 3: Run The Sweep

!!! warning "A paused process can still own a stale claim"
    Stop every writer of the product before this step.

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/crash.zarr" \
      --all-stale \
      --reason "cluster-crash" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned stale runs for quickstart_plugin:
      Abandoned:
        - quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd
      Released claim quickstart_plugin:zarr_append:default
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "run-crash-sweep") }}

## Step 4: Verify The Product Is Clean

List both statuses that block a writer, then the claims.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/crash.zarr" \
      --status started
    firecube chunks runs list \
      --target "file://${PWD}/out/crash.zarr" \
      --status damaged
    firecube chunks claims list \
      --target "file://${PWD}/out/crash.zarr"
    ```

    ```text
    No runs found for quickstart_plugin.
    No runs found for quickstart_plugin.
    No claims found.
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "verify-clean") }}

## Step 5: Run The Ingest Again

Run the original command with `--option resume_existing=true`. Keep the `--write-mode` of the first run.

=== "CLI"

    ```bash
    firecube ingest quickstart_plugin \
      --input-data "file://${PWD}/sample_data" \
      --target "file://${PWD}/out/crash.zarr" \
      --product-name quickstart_plugin \
      --write-mode staged \
      --option resume_existing=true
    ```

    The command prints a JSON summary. The summary begins with these lines:

    ```text
    {
      "plugin": "quickstart_plugin",
      "output_format": "zarr",
      "stored_at": "file:///tmp/firecube-docs/out/crash.zarr",
      "files": 14,
      "bytes": 4762,
      "duration_s": 0.007613420486450195,
      "schema_version": "v1",
      "metrics": {
    ```

=== "Python"

    {{ python_example("Product.ingest", "resume-after-crash") }}

## Step 6: Verify The New Run

List the runs again.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/crash.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    quickstart_plugin-host-35894a168db3474694f0449223066014 complete   active   2     3     
    quickstart_plugin-host-33fca75e104f41c983ffb8bbff25cadd abandoned  active   1     1     
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-runs-after-recovery") }}

The new run has the status `complete`. The sweep kept the old run as `abandoned`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `No stale runs found.` | The last heartbeat is less than 120 seconds old. | Wait. Run the sweep again. |
| The dry run lists fewer runs than step 1 | A run is not stale yet, or Firecube cannot read it. | Wait. Or abandon one run after you stop its process. See [Abandon A Stuck Run](abandon-a-stuck-run.md). |
| A `Left claim` line | The claim is fresh, more than one run can own it, or another writer replaced it. | Stop its writer. Then follow [Clear A Blocking Claim](clear-a-blocking-claim.md). |
| A `Skipped fresh:` list | A newer attempt of the run is live. | Leave the run alone. Its new process can still write. |
| `runs abandon --all-stale` exits 1 with `could not be listed` | Firecube could not list the claims, so it abandoned no run. | Fix the listing error. Run the sweep again. |
| The ingest refuses with `spans from a failed run exist` | The retry needs an explicit choice about earlier work. | See [Resume After A Failed Batch](resume-after-a-failed-batch.md). |
| The ingest refuses with `is complete as ledger entry` and says that the attempt marker is still present | The run committed. Its process did not finish its cleanup, or stopped before it. | Wait until the marker is stale, 120 seconds after its last heartbeat. Run the sweep of step 3. Then run the ingest again as in step 5. |
| A staged ingest refuses with `data object(s) of the array` and `no array document` | A staged promotion stopped after it published some data objects. The refusal names the array and a key prefix. It lists up to 10 keys and the total. | If the refusal says that the prefix also holds the documents of another array or group, keep those documents and their objects. Delete all data objects of the named array, including objects beyond the listed keys. Otherwise, delete everything under the named prefix. Then run the ingest again with `--option resume_existing=true`. |
| The ingest refuses with `has no readable metadata of its primary array but holds stored keys` | A group was created in part before the crash. A resume would restart it over the stored keys. | Restore the metadata of the group, or remove all keys under the group that the message names. Then run the ingest again. |

## What's Next

- **Next task:** [Rebuild The Checkpoint](rebuild-the-checkpoint.md) writes the checkpoint at once. The sweep needs no rebuild.
- **Task:** [Recover After A Killed Maintenance Command](recover-after-a-killed-maintenance-command.md) recovers one killed command.
- **Task:** [Abandon A Damaged Run](abandon-a-damaged-run.md) abandons a run that the sweep skips.
- **Concept:** [Staleness](../../concepts/staleness.md) explains when Firecube counts a run or a claim as stale.
- **Concept:** [Concurrent Runs](../../concepts/parallel-writes/concurrent-runs.md) explains why an unfinished run blocks a new run.
