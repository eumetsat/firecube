# Repeat Or Resume A Release

Operators use this task to run `release create` again for a version that already has a record. After it, the release is current, and no record is rewritten. Use it after an interrupted run, or to see that a release is current.

## Before You Begin

- Stop every writer of the product. The command takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the version has a record. Run `firecube release list`. See [List And Show Releases](list-and-show.md).
- Repeat the `--output` of the first run. For a pinned release, repeat `--retain-versions` and give no `--output`.
- If a kill stopped the first run, follow [Recover A Killed Release](recover-a-killed-release.md) first.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The examples use the release `1.0.0` of [Create A Copied Release](create-a-copied-release.md). On S3, substitute your target URI.

## Step 1: Repeat A Created Release

If the record names the same artifact and the metadata still equals its snapshot, the command leaves the store unchanged. It exits 0.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --yes-i-really-mean-it
    ```

    ```text
    release '1.0.0' is current already
    Release:      1.0.0
    Created:      2026-12-04T11:25:46+00:00
    Kind:         copied
    Snapshot:     2f1ac41280c11f109808d66456d4e5b18f6713f596aab42380d6cffb62b37f3e
    Inventory:    f3b128704f1b6ddb14eb3caba7ab261eab65507e9c254260ca12438027354181
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Run:          release-e740ccf4-f545-40ac-ba25-bb92c3b779c0
    Note:         first release
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "repeat-copied-release") }}

## Step 2: Find A Release That Is Not Current

A run that you stopped with Ctrl-C after the line `recorded release '1.0.0'` leaves a record and no current release. The list shows the release without the `*` mark. The next steps use that state.

=== "CLI"

    ```bash
    firecube release list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
      1.0.0  2026-12-04T11:28:15+00:00  kind=copied  snapshot=88a2b2b58d4bf3da1bc0114d3b98ce6ce2fb40ea1048162dd52414411bd22f89
    ```

=== "Python"

    {{ python_example("ProductRecords.list_releases", "list-unpublished-release") }}

## Step 3: Preview The Resume

If the record is the newest one, the command makes it current. It first verifies the artifact against the inventory. For a pinned release, it verifies every pin, the versioning and the lifecycle of the bucket.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --dry-run
    ```

    ```text
    would make release '1.0.0' current; no other file is written
    Dry run: nothing is written.
    Release:      1.0.0
    Would:        make the recorded release current
    Kind:         copied
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Note:         first release
    Version attr: -
    Writes:
      .firecube/releases/refs/current.json
    Unmet:        -
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "preview-resume-release") }}

## Step 4: Resume The Release

Run the command without `--dry-run`. The command writes the file `.firecube/releases/refs/current.json` and nothing else.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --yes-i-really-mean-it
    ```

    ```text
    release '1.0.0' recorded before; made it current
    release '1.0.0' resumed in run release-fb4db267-82fd-43f8-b5a8-701d001d15cb
    Release:      1.0.0
    Created:      2026-12-04T11:28:15+00:00
    Kind:         copied
    Snapshot:     88a2b2b58d4bf3da1bc0114d3b98ce6ce2fb40ea1048162dd52414411bd22f89
    Inventory:    73acdc85e8b2d379cfac1e0b63a4d68b0c30ee0ba5cd6528709d2b1fe1a2cfda
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Run:          release-018b710b-66c7-453f-940e-a762ade42c80
    Note:         first release
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "resume-copied-release") }}

List the releases again. The `*` mark names the release.

=== "CLI"

    ```bash
    firecube release list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    * 1.0.0  2026-12-04T11:28:15+00:00  kind=copied  snapshot=88a2b2b58d4bf3da1bc0114d3b98ce6ce2fb40ea1048162dd52414411bd22f89
    ```

=== "Python"

    {{ python_example("ProductRecords.list_releases", "list-releases") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Release '…' exists and records …, not …` | The record names another artifact, or the command gives none. | Repeat the `--output` that the record names in `Artifact:`. |
| `Release '…' exists, and release '…' was recorded after it` | A newer release exists. The current release never moves back. | Choose another version. |
| `release '…' exists and names snapshot …, and the store's metadata no longer matches it` | The metadata changed after the release. | Choose another version. |
| `Release '…' is recorded, and its artifact … does not hold what its inventory records` | The artifact changed or is missing. | Restore the artifact. See [Verify A Release](verify-a-release.md). Or choose another version. |
| `Release '…' is recorded, and its version pins do not hold` | A pinned version is lost. | Choose another version. See [Replace A Deleted Version](replace-a-deleted-version.md). |
| `Release '…' is recorded, and no pinned version is lost, but the bucket changed` | The versioning or the lifecycle of the bucket differs from the record. | Restore the recorded versioning and lifecycle. Run the command again. |
| `Cannot run release_create for product …: active write claim(s) exist` | Another run, or a killed run, holds the claim. | See [Recover A Killed Release](recover-a-killed-release.md). |

## What's Next

- **Next task:** [Verify A Release](verify-a-release.md) verifies the artifact of the current release.
- **Task:** [Recover A Killed Release](recover-a-killed-release.md) clears the claim of a killed run and deletes a partial artifact.
- **Concept:** [Releases](../../concepts/versioning/releases.md) explains why a version names one release.
