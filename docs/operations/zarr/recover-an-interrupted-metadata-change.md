# Recover An Interrupted Metadata Change

Operators use this task to free a product after a kill stopped `firecube zarr metadata set` or `firecube zarr metadata apply`. After it, the product has no stale run and no stale claim, and the command runs again. After Ctrl-C, skip this task and run the command again.

## Before You Begin

- Stop every writer of the product. Ask the scheduler, or use `ps` or `kubectl`.
- Wait 120 seconds after the kill. A run is stale 120 seconds after its last heartbeat. See [Staleness](../../concepts/staleness.md).
- If the product is on S3, configure the storage credentials.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. They show a product whose `zarr metadata set` a SIGKILL stopped. On S3, substitute your target URI.

## Step 1: Find The Stuck Run

List the recorded metadata revisions. The killed run has the status `started`.

=== "CLI"

    ```bash
    firecube zarr metadata list --target "file://${PWD}/out/cube.zarr"
    ```

    ```text
    2026-12-04T10:24:07+00:00  zarr-metadata-revision-60c7352a-85f1-46a0-96a9-576e55b5e5e7  firecube:ad-hoc-c5a58171-454f-431d-bbdf-4e453bdaef4c  firecube ad-hoc  executed  started  ad-hoc  note="add the title"
    ```

=== "Python"

    {{ python_example("ProductRecords.list_applied_metadata_revisions", "list-stuck") }}

## Step 2: Preview The Sweep

Add `--dry-run` to see which runs the sweep abandons and which claims it releases.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/cube.zarr" \
      --all-stale \
      --reason "killed zarr metadata set" \
      --dry-run
    ```

    ```text
    [dry-run] Would abandon stale runs for quickstart_plugin:
      - zarr-metadata-revision-60c7352a-85f1-46a0-96a9-576e55b5e5e7
      Would release claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "preview-metadata-sweep") }}

The run of step 1 must appear in the output. If it does not, the run is not stale yet. Wait, and run the preview again.

## Step 3: Run The Sweep

!!! warning "A paused process can still own a stale claim"
    Stop every writer of the product before this step.

Run the same command with `--yes-i-really-mean-it` instead of `--dry-run`. A clear of the claim alone is not enough, because the attempt marker of the run stays until the sweep.

=== "CLI"

    ```bash
    firecube chunks runs abandon \
      --target "file://${PWD}/out/cube.zarr" \
      --all-stale \
      --reason "killed zarr metadata set" \
      --yes-i-really-mean-it
    ```

    ```text
    Abandoned stale runs for quickstart_plugin:
      Abandoned:
        - zarr-metadata-revision-60c7352a-85f1-46a0-96a9-576e55b5e5e7
      Released claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "run-metadata-sweep") }}

## Step 4: Run The Command Again

Run the command of the killed run. Give the same arguments.

=== "CLI"

    ```bash
    firecube zarr metadata set title="Daily temperature" \
      --target "file://${PWD}/out/cube.zarr" \
      --note "add the title" \
      --yes-i-really-mean-it
    ```

    ```text
    set /:title
    class /:title: descriptive, allowed
    write zarr.json
    outcome: executed
    before snapshot 4c1390c8d67856f7fdf6b1fb96ebe2d4af8559f06b854b46069cd40d2b3a1be8
    wrote 1 of 1 planned documents
    step firecube:ad-hoc-5c053f6f-32aa-4b0a-8443-d6cf517f6cd0 executed in run zarr-metadata-revision-ff07c816-1ecc-4717-b630-68553302a472
    Warning: plugin quickstart_plugin produced this store. A rebuild from plugin code does not reproduce this ad-hoc change; firecube zarr metadata list marks it.
    ```

=== "Python"

    {{ python_example("ProductZarrMetadata.set", "run") }}

The rerun is a new run with a new id. The killed run keeps the status `abandoned`. `zarr metadata apply` also plans again after the sweep and records a new run.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Cannot run zarr_metadata_revision for product …: active write claim(s) exist` (exit 1) | The claim is not stale, or a process of the killed run still runs. A dry run refuses alike. | Stop the process. Wait 120 seconds. Run step 2 again. |
| The same refusal, and `claims list` reads `stale` | The attempt marker of the run stays until the sweep. | Run step 3. |
| `outcome: adopted` after the rerun of `zarr metadata set` | The killed run wrote the documents before it stopped. The rerun found the planned bytes. | None. The run is complete. |
| The sweep lists no run, but the claim remains | No run owns the claim, or a new writer began. | Stop the writer. Follow [Clear A Blocking Claim](../recover/clear-a-blocking-claim.md). |

## What's Next

- **Next task:** [Change Zarr Metadata](change-metadata.md) runs the change again with a preview first.
- **Task:** [Recover After A Crash](../recover/recover-after-a-crash.md) sweeps every stale run of a product after a crash.
- **Task:** [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md) covers the other maintenance commands.
- **Concept:** [Maintenance Runs](../../concepts/maintenance-runs.md#interrupt-and-kill) states what Ctrl-C and a kill leave behind.

