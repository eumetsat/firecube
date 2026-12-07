# Recover A Killed Release

Operators use this task to recover a product after a kill stopped `release create`. After it, the product holds no stale claim and no partial artifact, and the release exists. Use it when a rerun of the command refuses.

## Before You Begin

- Stop every writer of the product. Ask the scheduler, or use `ps` or `kubectl`.
- Wait 120 seconds after the kill. A claim and its attempt marker are stale 120 seconds after the last heartbeat. See [Staleness](../../concepts/staleness.md).
- Know the `--output` of the killed release. The partial artifact sits there.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. A kill stopped `release create 1.0.0` of the cube `out/killed.zarr` after it wrote the zip file and before it wrote the record. On S3, substitute your target URI.

## Step 1: Sweep The Run And The Claim

The kill leaves a run with the status `started` and the exclusive maintenance claim. Abandon the stale run and release its claim. Preview the sweep first. See [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md).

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
        - release-d06e67ee-de7a-4bf5-854f-c152c24d7ed4
      Released claim quickstart_plugin:maintenance:exclusive
    ```

=== "Python"

    {{ python_example("ProductChunkRuns.abandon_stale", "run-killed-sweep") }}

## Step 2: Read The Record

Find out whether the version has a release record. The command exits 1 when the version has none.

=== "CLI"

    ```bash
    firecube release show 1.0.0 --target "file://${PWD}/out/killed.zarr"
    ```

    ```text
    Error: product quickstart_plugin has no release '1.0.0'
    ```

=== "Python"

    {{ python_example("ProductRecords.find_release", "find-killed-release") }}

If the version has a record, keep the artifact. Skip step 3. Go to [Repeat Or Resume A Release](repeat-or-resume-a-release.md).

## Step 3: Delete The Partial Artifact

!!! warning "A live writer loses its staging entry"
    Make sure that no `release create` and no `release export` writes to the destination before you delete anything.

Find the destination in the record of the run with the status `started`. The command prints the key `artifact`.

```bash
jq -r '.meta.artifact' out/killed.zarr/.firecube/runs/release-*/events-*.jsonl
```

```text
file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
```

Delete the zip file and the staging files beside it. A kill during the write leaves the files `<zip path>.<id>.release-partial`.

```bash
rm -f -- "${PWD}/releases/quickstart_plugin-1.0.0.zip" "${PWD}/releases/quickstart_plugin-1.0.0.zip".*.release-partial
```

The command prints nothing.

## Step 4: Run The Release Again

Run the original command again. Use the same version and, for a copied release, the same or a new `--output`.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/killed.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --note "first release" \
      --yes-i-really-mean-it
    ```

    ```text
    snapshot 4510ced8245352e8d82c688efdb2c949a5dcbb795b2d5d13ef287e568495bff6
    inventory e48ac3613e4b6e9a51e8fca4f79a5c8860e2f0352c8ca2e99bffab2b3f90812a lists 34 objects
    artifact file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip holds 37 objects, checked; 37448 bytes
    recorded release '1.0.0' at snapshot 4510ced8245352e8d82c688efdb2c949a5dcbb795b2d5d13ef287e568495bff6
    release '1.0.0' is current
    release '1.0.0' created in run release-c3911238-2ce5-49fc-84c3-27f82c2f9312
    Release:      1.0.0
    Created:      2026-12-04T11:30:42+00:00
    Kind:         copied
    Snapshot:     4510ced8245352e8d82c688efdb2c949a5dcbb795b2d5d13ef287e568495bff6
    Inventory:    e48ac3613e4b6e9a51e8fca4f79a5c8860e2f0352c8ca2e99bffab2b3f90812a
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Run:          release-c3911238-2ce5-49fc-84c3-27f82c2f9312
    Note:         first release
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "rerun-after-kill") }}

## Step 5: Verify The Release

Verify the artifact against the inventory:

=== "CLI"

    ```bash
    firecube release verify 1.0.0 --target "file://${PWD}/out/killed.zarr"
    ```

    ```text
    Release 1.0.0: intact
    archive: present
    checked: 37 objects
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-rerun-release") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Target file already exists: …` (exit 1) | The partial artifact still sits at `--output`. | Run step 3. |
| `Cannot run release_create for product …: active write claim(s) exist` | The claim of the killed run is not released. | Wait until the run is stale. Run step 1 again. |
| `No stale runs found.` | The last heartbeat is less than 120 seconds old. | Wait. Run step 1 again. |

## What's Next

- **Next task:** [Repeat Or Resume A Release](repeat-or-resume-a-release.md) makes a recorded release current.
- **Task:** [Recover After A Killed Maintenance Command](../recover/recover-after-a-killed-maintenance-command.md) covers the other maintenance commands.
- **Concept:** [Exclusive Maintenance](../../concepts/maintenance-runs.md) explains the claim and what a kill leaves.
