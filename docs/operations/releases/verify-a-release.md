# Verify A Release

Operators use this task to verify that the artifact or the version pins of a release still equal the inventory of the release. After it, you know whether the release holds.

## Before You Begin

- Make sure that the release exists. See [List And Show Releases](list-and-show.md).
- Make sure that you can read the artifact. For a pinned release, use an S3 product and `--storage-driver fsspec`.

The command reads the artifact of a copied release, or the bucket versions of a pinned release. It never reads the live cube. It takes no claim and leaves the store unchanged. To see what changed in the live cube, see [Compare Releases](compare.md).

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The cube is `out/quickstart_plugin_out.zarr`. It holds the copied releases `1.0.0` and `1.1.0`. Someone changed the zip file of `1.1.0` after the release. On S3, substitute your target URI.

## Step 1: Verify An Intact Release

The command hashes every object of the zip file. Without a version, it verifies the current release. The command exits 0 when the release holds.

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

## Step 2: Verify A Changed Artifact

The first line names the verdict. The lines below it name each key that the artifact lost, changed or added. The command exits 1 when the release does not hold.

=== "CLI"

    ```bash
    firecube release verify 1.1.0 --target "file://${PWD}/out/quickstart_plugin_out.zarr"
    ```

    ```text
    Release 1.1.0: does not hold
    archive: changed
      changed: default/temperature_c/c/0/0/0
    checked: 39 objects
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-changed-release") }}

A changed artifact cannot be repaired in the record. Replace the file with a good copy, or create a new release. See [Create A Copied Release](create-a-copied-release.md).

## Step 3: Verify A Pinned Release By Sample

For a pinned release, the command sends one HEAD request for each pinned version. On a large release, add `--sample` to test a random subset. The sample is a hint, not a proof that every version exists.

=== "CLI"

    ```bash
    firecube release verify 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec \
      --sample 10
    ```

    ```text
    Release 3.0.0: intact
    versioning: unchanged
    lifecycle: unchanged
    inventory: intact
    checked: sample 10
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-sample") }}

A sample that is not smaller than the number of versions tests all of them and prints `checked: all`. A copied release ignores `--sample`.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `archive: missing` (exit 1) | No file exists at the zip path that the release records. | Put the file back at the path in `Artifact:` of `release show`. If the file is lost, create a new release. |
| `archive: changed` (exit 1) | The zip file differs from the inventory. | Read the listed keys. Replace the file with a good copy. |
| `artifact: changed` (exit 1) | An object of a store artifact differs, is absent or is extra. | Read the listed keys. Restore the store from a good copy, or delete the extra object. |
| `versioning: changed` (exit 1) | The versioning state of the bucket is not the recorded one. | Enable versioning again. If the change is intended, create a new release. |
| `lifecycle: changed` (exit 1) | A rule now expires noncurrent versions of the product, or the lifecycle cannot be read. | Delete the rule, or grant `s3:GetLifecycleConfiguration`. |
| `inventory: lost N` (exit 1) | N pinned versions are gone, are delete markers, have another size or cannot be reached. | If the version exists, restore access. If it is deleted, see [Replace A Deleted Version](replace-a-deleted-version.md). |
| `A pinned release needs an s3 product on the fsspec storage driver` (exit 1) | The command used the `obstore` driver, or the product is not on S3. | Add `--storage-driver fsspec` on an S3 product. |
| `product … has no release '…'` (exit 1) | The version does not exist. | See [List And Show Releases](list-and-show.md). |

## What's Next

- **Next task:** [Replace A Deleted Version](replace-a-deleted-version.md) creates a new pinned release after a loss.
- **Next task:** [Export A Pinned Release](export.md) copies the pinned bytes before a bucket rule destroys them.
- **Task:** [Compare Releases](compare.md) shows what changed in the live cube since a release.
- **Concept:** [Pinned Releases](../../concepts/versioning/pinned-releases.md) explains what a pinned release needs from the bucket.
