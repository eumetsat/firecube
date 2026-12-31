# Recover After A Killed Maintenance Command

Operators use this task to free a product after a kill stopped a maintenance command. After it, the product has no stale run and no stale claim, and the command runs again. A kill is a SIGKILL or a pod eviction. After Ctrl-C, run the command again. The examples show a product whose `release create` a SIGKILL stopped.

## Before You Begin

- Stop every writer of the product. Ask the scheduler, or use `ps` or `kubectl`.
- Wait 120 seconds after the kill. The claim and the attempt marker are stale 120 seconds after the last heartbeat.
- Pass the product URI to every command with `--target`.
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. On S3, substitute your target URI.

## Step 1: Find The Killed Run

List the runs that have not ended, then the write claims. The killed command left a `started` run and a claim.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/out/killed.zarr" \
      --status started
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    release-8b855209-519f-4410-adc3-7f2f98c31c7d started    stale    1     1     
    ```

    ```bash
    firecube chunks claims list \
      --target "file://${PWD}/out/killed.zarr"
    ```

    ```text
    Product                  State    Owner                    Domain
    --------------------------------------------------------------------------------------------
    quickstart_plugin        stale    release-8b855209-519f-4410-adc3-7f2f98c31c7d quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-killed-run") }}

    {{ python_example("ProductRecords.held_claims", "list-killed-claim") }}

The column `State` reads `stale` when the sweep can act. If it reads `active`, wait and list again.

## Step 2: Preview The Sweep

Add `--dry-run` to see which runs the sweep abandons and which claims it releases.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/killed.zarr" \
      --all-stale \
      --reason "killed release create" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon stale runs for quickstart_plugin:
      - release-8b855209-519f-4410-adc3-7f2f98c31c7d
      Would release claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "preview-killed-sweep") }}

## Step 3: Run The Sweep

!!! warning "A paused process can still own a stale claim"
    Stop every writer of the product before this step.

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`. The sweep also removes the attempt marker of the run. A clear of the claim alone leaves the marker, and the rerun refuses.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/killed.zarr" \
      --all-stale \
      --reason "killed release create" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned stale runs for quickstart_plugin:
      Abandoned:
        - release-8b855209-519f-4410-adc3-7f2f98c31c7d
      Released claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "run-killed-sweep") }}

## Step 4: Run The Command Again

Run the killed command with the same arguments. The table names what each command leaves behind and the task that finishes it.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/killed.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --note "first release" \
      --yes-i-really-mean-it
    ```

    ```text
    snapshot 873e9e94eadd93b409104c52c14c6c502cd0aa554f550fd862993edcfa8df4b3
    inventory e938a0246a8d7a3a891db2fd73019025c4bbea24b442a74a2c19a69c39cce628 lists 32 objects
    artifact file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip holds 35 objects, checked; 31206 bytes
    recorded release '1.0.0' at snapshot 873e9e94eadd93b409104c52c14c6c502cd0aa554f550fd862993edcfa8df4b3
    release '1.0.0' is current
    release '1.0.0' created in run release-9bbb2ce0-2e1c-4ab3-865a-533078176a1a
    Release:      1.0.0
    Created:      2026-12-04T11:11:35+00:00
    Kind:         copied
    Snapshot:     873e9e94eadd93b409104c52c14c6c502cd0aa554f550fd862993edcfa8df4b3
    Inventory:    e938a0246a8d7a3a891db2fd73019025c4bbea24b442a74a2c19a69c39cce628
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Run:          release-9bbb2ce0-2e1c-4ab3-865a-533078176a1a
    Note:         first release
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "rerun-after-kill") }}

| Command | A kill leaves | Task |
|---|---|---|
| `archive create` | The claim `<label>:maintenance:archive_create`. No run. | [Create A Full Archive](../archive/create-a-full-archive.md) |
| `archive restore` | The claim `<label>:maintenance:exclusive`. A `started` run `archive-restore-…`. | [Recover From An Interrupted Restore](../archive/recover-from-an-interrupted-restore.md) |
| `release create` | The claim `<label>:maintenance:exclusive`. A `started` run `release-…`. | [Recover A Killed Release](../releases/recover-a-killed-release.md) |
| `chunks delete` | A `started` run `maintenance-delete-…`, its attempt marker and the claim that the run owns. | [Delete Span Records](../chunk-manager/delete-data-and-records.md) |
| `chunks delete-span` | A `started` run `maintenance-delete-spans-…`, its attempt marker and the claim that the run owns. | [Delete The Data Of A Span](../chunk-manager/delete-the-data-of-a-span.md) |
| `snapshot restore` | The claim `<label>:maintenance:exclusive`. A `started` run `snapshot-restore-…`. | [Restore A Snapshot](../snapshots/restore.md) |
| `zarr metadata set`, `zarr metadata apply` | The claim `<label>:maintenance:exclusive`. A `started` run `zarr-metadata-revision-…`. | [Recover An Interrupted Metadata Change](../zarr/recover-an-interrupted-metadata-change.md) |
| `zarr rechunk` | The exclusive claim on the source and on the output. A `started` run `rechunk-…` on the output. | [Resume A Rechunk](../zarr/rechunk/resume.md) |
| `zarr upgrade` | The claim `<label>:maintenance:exclusive`. A `started` run `upgrade-…`. | [Resume An Interrupted Upgrade](../zarr/upgrade/resume.md) |

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Cannot run release_create for product …: active write claim(s) exist` (exit 1) | The kill left the claim and the attempt marker. | Run steps 1 to 3. |
| `No stale runs found.` | The last heartbeat is less than 120 seconds old. | Wait. Run the sweep again. |
| The rerun refuses after you abandoned the run by `--run-id` | The abandon leaves the attempt marker until the sweep removes it. | Run steps 2 and 3. |
| A killed `chunks delete` or `chunks delete-span` leaves records or data | The deletion changes the data before it changes any record. A reader can see a span whose data reads as fill values. | Run steps 1 to 3. Plan the deletion again and run it. The second run deletes what the killed run left. |
| A claim of a deletion that an earlier version killed stays after the sweep | The earlier version gave the claim another owner id, so the abandon does not release it. | Run `firecube chunks claims clear --target "file://${PWD}/out/killed.zarr" --all-stale --yes-i-really-mean-it`. See [Clear A Blocking Claim](clear-a-blocking-claim.md). |
| A `Left claim` line | The claim is fresh, more than one run can own it, or another writer replaced it. | Stop its writer. Then follow [Clear A Blocking Claim](clear-a-blocking-claim.md). |
| The `chunks runs list` output shows a `damaged` run | The sweep skips a damaged run. | See [Abandon A Damaged Run](abandon-a-damaged-run.md). |

## What's Next

- **Task:** [Recover After A Crash](recover-after-a-crash.md) sweeps the stale runs and claims of a crashed ingest.
- **Task:** [Abandon A Stuck Run](abandon-a-stuck-run.md) ends one run before it is stale.
- **Task:** [Clear A Blocking Claim](clear-a-blocking-claim.md) releases one claim that no run owns.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains which writers a maintenance run refuses.
- **Concept:** [Staleness](../../concepts/staleness.md) explains when Firecube counts a claim or a run as stale.
