# Read A Pinned Release From Python

Python users use this task to read the bytes of a pinned release without a copy. After it, a read-only Zarr store serves every key at the version identifier that the release pins.

## Before You Begin

- Make sure that the release is pinned. See [Pinned Releases](../../concepts/versioning/pinned-releases.md).
- Use an S3 product on the `fsspec` driver. [`open_product`][firecube.open_product] uses that driver by default. The `obstore` driver cannot read an object by version.
- Build the storage settings with [`StorageDriverConfig.from_options`][firecube.StorageDriverConfig.from_options]. The Python door reads no `FIRECUBE_*` variable. See [Configure S3 Access](../s3-access.md).
- Install `zarr` in the environment.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `s3://firecube-docs/products/quickstart_plugin_out.zarr`. The release `3.0.0` is pinned.

## Step 1: Read The Release Kind

Read the record of the release. A pinned release shows the kind `pinned` and no artifact.

=== "CLI"

    ```bash
    firecube release show 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec
    ```

    ```text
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

    {{ python_example("ProductRecords.read_release", "show-pinned-release") }}

## Step 2: Open The Store

[`ProductRelease.open_store`][firecube.ProductRelease.open_store] returns the store. Open it with `zarr.open_group` and `mode="r"`. Use the store inside the `with` block of the product only. The example prints the arrays of the group `default`.

=== "Python"

    {{ python_example("ProductRelease.open_store", "open-pinned-store") }}

Save the example as `read_pinned_release.py`. Run the script with the activated environment:

```bash
python read_pinned_release.py
```

The store lists the payload objects of the release only. It lists no object under `.firecube/`. A key that the release lacks reads as absent. A write raises `PermissionError`. The store holds no claim, so you close nothing.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| [`ReleaseNotFoundError`][firecube.errors.ReleaseNotFoundError] | The product has no such release. | Run `firecube release list`. See [List And Show Releases](list-and-show.md). |
| [`ReleaseNotPinnedError`][firecube.errors.ReleaseNotPinnedError] | The release is copied. The attribute `artifact` names its zip file. | Open the artifact. See [Read An Archive With Xarray](../archive/read-a-release-with-xarray.md). |
| [`ReleaseRefusedError`][firecube.errors.ReleaseRefusedError] | The storage driver cannot read an object by version. | Open the product with the `fsspec` driver. |

## What's Next

- **Next task:** [Export A Pinned Release](export.md) copies the pinned bytes to an artifact.
- **Task:** [Verify A Release](verify-a-release.md) verifies that the pinned versions still exist.
- **Concept:** [Pinned Releases](../../concepts/versioning/pinned-releases.md) explains the contract of a pinned release.
