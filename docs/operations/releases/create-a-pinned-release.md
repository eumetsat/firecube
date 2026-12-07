# Create A Pinned Release

Operators use this task to name one state of a product on a versioned S3 bucket without copying its bytes. After it, the product has a pinned release that records the version identifier of every object.

!!! note "Experimental"
    The option `--retain-versions` is experimental. Run `release verify` after the first release.

## Before You Begin

- Stop every writer of the product. The release takes the exclusive maintenance claim, and the listing of versions is coherent only while every writer is stopped. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Use an S3 product and `--storage-driver fsspec`. Only that driver lists object versions.
- Enable versioning on the bucket. Firecube refuses a bucket with versioning suspended or absent.
- Delete every enabled lifecycle rule that expires noncurrent versions under the prefix of the product.
- Grant the permission `s3:GetLifecycleConfiguration` on the bucket.
- Give every current object a version identifier. Copy each object that was written before versioning over itself.
- If the plugin names a version attribute, write the version into it first. See [Write The Dataset Version Before A Release](write-the-dataset-version.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `s3://firecube-docs/products/quickstart_plugin_out.zarr`. See [Configure S3 Access](../s3-access.md) for the credentials and the endpoint.

## Step 1: Preview The Release

Add `--dry-run` to run every refusal of the release from reads only. The preview names the version identifiers that the bucket holds and leaves the store unchanged.

=== "CLI"

    ```bash
    firecube release create 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec \
      --retain-versions \
      --dry-run
    ```

    ```text
    the bucket holds a version id for each of 20 current objects
    would record release '3.0.0' and make it current; nothing is written
    Dry run: nothing is written.
    Release:      3.0.0
    Would:        record the release and make it current
    Kind:         pinned
    Artifact:     -
    Note:         -
    Version attr: -
    Writes:
      .firecube/metadata/
      .firecube/releases/inventories/
      .firecube/releases/3.0.0.json
      .firecube/releases/refs/current.json
    Unmet:        -
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "preview-pinned-release") }}

The command exits 0 when the list of unmet conditions is empty. It exits 1 when the list holds a condition.

## Step 2: Create The Release

!!! warning "A writer outside Firecube ignores the maintenance claim"
    Stop every writer of the product before this step.

Run the command without `--dry-run`. On a terminal, the CLI asks for confirmation. Off a terminal, it exits 2 until you add `--yes-i-really-mean-it`.

=== "CLI"

    ```bash
    firecube release create 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec \
      --retain-versions \
      --note pinned \
      --yes-i-really-mean-it
    ```

    ```text
    the bucket holds a version id for each of 20 current objects
    snapshot 3bb835602c7b9b11dafe59a6ff2bb88d1f8bc73afe827d0622dcfe89d90bd868
    inventory 289c4fdc06b91dc7c756de356e99a490eedaf9d27a1c53a5f74689c9a1c749c3 pins 30 object versions and 1 delete markers
    recorded release '3.0.0' at snapshot 3bb835602c7b9b11dafe59a6ff2bb88d1f8bc73afe827d0622dcfe89d90bd868
    release '3.0.0' is current
    release '3.0.0' created in run release-95ad2a71-9333-493b-8ecc-3b997e7b5cdf
    Release:      3.0.0
    Created:      2026-12-04T11:31:49+00:00
    Kind:         pinned
    Snapshot:     3bb835602c7b9b11dafe59a6ff2bb88d1f8bc73afe827d0622dcfe89d90bd868
    Inventory:    289c4fdc06b91dc7c756de356e99a490eedaf9d27a1c53a5f74689c9a1c749c3
    Artifact:     -
    Run:          release-95ad2a71-9333-493b-8ecc-3b997e7b5cdf
    Note:         pinned
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "create-pinned-release") }}

The line `Kind` reads `pinned`, and the line `Artifact` reads `-`. The bucket keeps the bytes.

## Step 3: Verify The Release

Verify every pinned version against the bucket. The command sends one HEAD request for each version.

=== "CLI"

    ```bash
    firecube release verify 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec
    ```

    ```text
    Release 3.0.0: intact
    versioning: unchanged
    lifecycle: unchanged
    inventory: intact
    checked: all
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-pinned-release") }}

Keep versioning enabled for as long as you rely on the release. Do not add a rule that expires noncurrent versions of the product. The verification does not detect a rule that moves versions to an archive storage class such as `GLACIER`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `--retain-versions needs an s3 product on the fsspec storage driver` (exit 1) | The product is not on S3, or the driver is `obstore`. | Use `--storage-driver fsspec` on an S3 product. |
| `The bucket of … has versioning absent` (or `suspended`) (exit 1) | The bucket keeps no versions. | Enable versioning. Run the command again. |
| `The lifecycle rule '…' of the bucket … expires noncurrent versions` (exit 1) | An enabled rule would delete the pinned versions. | Disable the rule, or limit it to another prefix. Run the command again. |
| `The lifecycle of the bucket … cannot be read` (exit 1) | The credentials lack `s3:GetLifecycleConfiguration`. | Grant the permission. Run the command again. |
| `… current objects of … have no usable version id` (exit 1) | Objects were written before versioning. | Copy each object over itself. Run the command again. |
| `Cannot run release_create for product …: active write claim(s) exist` | Another run, or a killed run, holds the claim. | See [Recover A Killed Release](recover-a-killed-release.md). |

## What's Next

- **Next task:** [Verify A Release](verify-a-release.md) tests a sample of the pinned versions.
- **Next task:** [Export A Pinned Release](export.md) copies the pinned bytes before a bucket rule destroys them.
- **Task:** [Read A Pinned Release From Python](read-a-pinned-release.md) reads the pinned bytes without a copy.
- **Concept:** [Pinned Releases](../../concepts/versioning/pinned-releases.md) explains what a pinned release needs from the bucket.
