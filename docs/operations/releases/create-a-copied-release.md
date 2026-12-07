# Create A Copied Release

Operators use this task to write a copied release of a finished product. After it, the product has a named release and a zip file that holds its bytes. A pinned release keeps no copy. See [Create A Pinned Release](create-a-pinned-release.md) for that kind.

## Before You Begin

- Stop every writer of the product. The release takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Make sure that the store records a product label. The cube of [Run Ingestion](../../getting-started/learn/run-an-ingest.md) does.
- Choose a destination that does not exist.
- If the plugin names a version attribute, write the version into it first. See [Write The Dataset Version Before A Release](write-the-dataset-version.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The cube is `out/quickstart_plugin_out.zarr`, and the release goes to `releases/`. On S3, substitute your target URI.

## Step 1: Preview The Release

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before step 2.

Preview the release with `--dry-run`. The preview shows what the command writes and what the product does not meet. A dry run reads only. It leaves the store unchanged and asks no confirmation.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --dry-run
    ```

    ```text
    would record release '1.0.0' and make it current; nothing is written
    Dry run: nothing is written.
    Release:      1.0.0
    Would:        record the release and make it current
    Kind:         copied
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
    Note:         -
    Version attr: -
    Writes:
      .firecube/metadata/
      .firecube/releases/inventories/
      file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip
      .firecube/releases/1.0.0.json
      .firecube/releases/refs/current.json
    Unmet:        -
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "preview-copied-release") }}

The command exits 0 when the list of unmet conditions is empty. It exits 1 when the list holds a condition. Each condition names the command to run first.

## Step 2: Create The Release

Run the command again without `--dry-run`. On a terminal, the CLI asks for confirmation. Off a terminal, it exits 2 until you add `--yes-i-really-mean-it`. The option `--note` records a note with the release.

=== "CLI"

    ```bash
    firecube release create 1.0.0 \
      --target "file://${PWD}/out/quickstart_plugin_out.zarr" \
      --output "file://${PWD}/releases/quickstart_plugin-1.0.0.zip" \
      --note "first release" \
      --yes-i-really-mean-it
    ```

    ```text
    snapshot 2f1ac41280c11f109808d66456d4e5b18f6713f596aab42380d6cffb62b37f3e
    inventory f3b128704f1b6ddb14eb3caba7ab261eab65507e9c254260ca12438027354181 lists 29 objects
    artifact file:///tmp/firecube-docs/releases/quickstart_plugin-1.0.0.zip holds 32 objects, checked; 28168 bytes
    recorded release '1.0.0' at snapshot 2f1ac41280c11f109808d66456d4e5b18f6713f596aab42380d6cffb62b37f3e
    release '1.0.0' is current
    release '1.0.0' created in run release-e740ccf4-f545-40ac-ba25-bb92c3b779c0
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

    {{ python_example("ProductRelease.create", "create-copied-release") }}

The command writes the zip file, records the release and makes it current. A `.zip` destination is always a local file. To write a plain Zarr store, name a directory or an S3 prefix in `--output`. The zip writer reads each object whole, so memory use equals the size of the largest object.

## Step 3: Verify The Release

List the releases of the product. The `*` mark names the current release.

=== "CLI"

    ```bash
    firecube release list --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    * 1.0.0  2026-12-04T11:33:39+00:00  kind=copied  snapshot=445b1e015e5dcb297574874a6222f2ee862971307af8af2fed55c5c7ed285ba7
    ```

=== "Python"

    {{ python_example("ProductRecords.list_releases", "list-releases") }}

Verify the artifact against the inventory:

=== "CLI"

    ```bash
    firecube release verify 1.0.0 --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Release 1.0.0: intact
    archive: present
    checked: 32 objects
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-copied-release") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Give exactly one of --output and --retain-versions.` (exit 2) | The command has both options or neither. | Give `--output` for a copied release. |
| `Confirmation required: release create changes the store` (exit 2) | The command runs off a terminal without `--yes-i-really-mean-it`. | Preview with `--dry-run`. Then add the flag. |
| `records no product label. Record one with firecube adopt` (exit 2) | The store records no label. | Run `firecube adopt`. See [Adopt A Foreign Store](../zarr/adopt-a-foreign-store.md). |
| `Target file already exists: …` (exit 1) | A file exists at `--output`. | Choose a new path. If a kill left the file, see [Recover A Killed Release](recover-a-killed-release.md). |
| `Release '…' exists and records …, not …` (exit 1) | The version has a record with another artifact. | Choose another version. To finish that release, see [Repeat Or Resume A Release](repeat-or-resume-a-release.md). |
| `a zip artifact is a local file:// URI` (exit 2) | A remote URI ends in `.zip`. | Name a local file, or name a prefix for a Zarr store. |
| `No Zarr v3 root metadata found at …` (dry run) | A zip artifact needs a Zarr v3 product. | Run `firecube zarr upgrade`, or name a directory in `--output`. |
| `Cannot run release_create for product …: active write claim(s) exist` | Another run, or a killed run, holds the claim. | See [Recover A Killed Release](recover-a-killed-release.md). |
| `Aborted!` (exit 130) | You pressed Ctrl-C. | Read the run status with `chunks runs list`. If the run is `failed`, see [Repeat Or Resume A Release](repeat-or-resume-a-release.md). |

## What's Next

- **Next task:** [Verify A Release](verify-a-release.md) reads each verdict of `release verify`.
- **Next task:** [Create An Incremental Archive](../archive/create-an-incremental-archive.md) writes a backup that starts from a release.
- **Task:** [Create A Pinned Release](create-a-pinned-release.md) pins object versions and copies no bytes.
- **Concept:** [Releases](../../concepts/versioning/releases.md) explains the content and the artifact of a release.
- **Reference:** [`firecube release create`](../../reference/cli.md) lists every option.
