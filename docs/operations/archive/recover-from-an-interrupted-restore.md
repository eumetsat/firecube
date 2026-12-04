# Recover From An Interrupted Restore

Operators use this task to free a target that a killed `archive restore` left behind. After it, the stale run and the claim are gone, and the target holds the whole archive.

## Before You Begin

- Stop every writer of the target. Ask the scheduler, or use `ps` or `kubectl`.
- Wait 120 seconds after the kill. A run is stale 120 seconds after its last heartbeat. See [Staleness](../../concepts/staleness.md).
- Pass the target URI to every command with `--target`.
- After Ctrl-C, go to step 4. The command records the run as `failed` and releases the claim.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. A kill stopped the restore of `archives/quickstart_plugin.zip` into `restored/interrupted.zarr`. The archive is intact. On S3, substitute your target URI.

## Step 1: Find The Leftovers

A kill leaves a run with the status `started` and the exclusive maintenance claim of the target. List both. The column `State` reads `stale` when the sweep can act.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/restored/interrupted.zarr" \
      --status started
    ```

    ```text
    Run ID                               Status     State    Parts Events
    --------------------------------------------------------------------------------
    archive-restore-eecac57d-65f2-4381-9a83-b08add2bf9b2 started    stale    2     2     
    ```

    ```bash
    firecube chunks claims list \
      --target "file://${PWD}/restored/interrupted.zarr"
    ```

    ```text
    Product                  State    Owner                    Domain
    --------------------------------------------------------------------------------------------
    quickstart_plugin        stale    archive-restore-eecac57d-65f2-4381-9a83-b08add2bf9b2 quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-interrupted-run") }}

    {{ python_example("ProductRecords.held_claims", "list-interrupted-claim") }}

If the column reads `active`, wait and list again.

## Step 2: Preview The Sweep

Add `--dry-run` to see which run the sweep abandons and which claim it releases.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/restored/interrupted.zarr" \
      --all-stale \
      --reason "killed archive restore" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon stale runs for quickstart_plugin:
      - archive-restore-eecac57d-65f2-4381-9a83-b08add2bf9b2
      Would release claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "preview-interrupted-sweep") }}

## Step 3: Run The Sweep

!!! warning "A paused process can still own a stale claim"
    Stop every writer of the target before this step.

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/restored/interrupted.zarr" \
      --all-stale \
      --reason "killed archive restore" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned stale runs for quickstart_plugin:
      Abandoned:
        - archive-restore-eecac57d-65f2-4381-9a83-b08add2bf9b2
      Released claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "run-interrupted-sweep") }}

## Step 4: Restore Again

The target can hold a partial restore. Run the restore again with `--overwrite`, so that the target ends with the content of the archive.

=== "CLI"

    ```bash
    firecube archive restore \
      --archive "file://${PWD}/archives/quickstart_plugin.zip" \
      --target "file://${PWD}/restored/interrupted.zarr" \
      --overwrite \
      --yes-i-really-mean-it
    ```

    ```text
    Zarr restored: /tmp/firecube-docs/restored/interrupted.zarr
      Groups: default
      Variables: default/firecube_timestamp_state, default/humidity_pct, default/temperature_c
      Coordinates: default/latitude, default/longitude, default/timestamp
      Control-plane: restored
    ```

=== "Python"

    {{ python_example("restore_archive", "restore-again") }}

## Step 5: List The Runs

List the runs of the target. The new restore run has the status `complete`. The list keeps the abandoned run.

=== "CLI"

    ```bash
    firecube chunks runs list \
      --target "file://${PWD}/restored/interrupted.zarr"
    ```

    ```text
    Run ID                               Status     State    Parts Events Skipped
    ---------------------------------------------------------------------------------------
    archive-restore-154d0d50-a37d-47f0-bd0b-5aeff90855a6 complete   active   3     3      0      
    archive-restore-eecac57d-65f2-4381-9a83-b08add2bf9b2 abandoned  active   2     2      0      
    release-3cae88e4-8413-4d8f-a431-acbdf4d1c18f complete   active   2     2      0      
    quickstart_plugin-host-1021503f82ec4a8c8ee961569f4be63e complete   active   2     3      3      
    quickstart_plugin-host-e0aa015e0bea4ba98e5c1120eefffb27 complete   active   2     3      0      
    ```

=== "Python"

    {{ python_example("ProductRecords.list_runs", "list-restored-runs") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Cannot run archive_restore for product …: active write claim(s) exist` (exit 1) | The kill left the claim and the attempt marker of the run. | Run steps 1 to 3. |
| `No stale runs found.` | The last heartbeat of the run is less than 120 seconds old. | Wait. Run the sweep again. |
| `Warning: the failure of run <run-id> is not recorded` | The restore failed, and Firecube could not record the failure. The run stays `started`. | Run steps 1 to 4. |
| The sweep prints a `Left claim` line, or the list shows a `damaged` run | The sweep skips that claim or run. | See [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md). |
| `Aborted!` (exit 130) | You pressed Ctrl-C during step 4. Firecube recorded the run as `failed`. | Run step 4 again. |

## What's Next

- **Task:** [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md) sweeps the leftovers of any maintenance command.
- **Task:** [Inspect An Archive](inspect.md) validates the archive before you restore it again.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains the claim of a restore.
- **Reference:** [CLI Reference](../../reference/cli.md) lists every option of `chunks runs abandon`.
