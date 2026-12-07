# Replace A Deleted Version

Operators use this task to recover from a lost object version of a pinned release. After it, a new pinned release holds the recovered bytes, and `release verify` passes for the new release.

## Before You Begin

- Stop every writer of the product. The new release takes the exclusive maintenance claim. See [Before You Run A Maintenance Command](../maintenance/index.md).
- Keep a copy of the bytes of each lost key. Firecube cannot restore them.
- Configure the S3 access of the product, and the same credentials for the `aws` command. See [Configure S3 Access](../s3-access.md).

A copy of the bytes does not repair the old release. The bucket gives the copy a new version identifier, and the old release pins the old identifier. The old release stays in the record and keeps failing.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `s3://firecube-docs/products/quickstart_plugin_out.zarr`. Someone deleted one version of the release `3.0.0`. The file `recovered/temperature_c_0_0_0` holds its bytes.

## Step 1: Find The Loss

Verify the release. The lines `inventory: lost` and `lost:` name each lost key.

=== "CLI"

    ```bash
    firecube release verify 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec
    ```

    ```text
    Release 3.0.0: does not hold
    versioning: unchanged
    lifecycle: unchanged
    inventory: lost 1
      lost: default/temperature_c/c/0/0/0
    checked: all
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-lost-version") }}

## Step 2: Write The Bytes Again

Write the bytes to the same key.

```bash
aws s3 cp --no-progress recovered/temperature_c_0_0_0 \
  s3://firecube-docs/products/quickstart_plugin_out.zarr/default/temperature_c/c/0/0/0
```

```text
upload: recovered/temperature_c_0_0_0 to s3://firecube-docs/products/quickstart_plugin_out.zarr/default/temperature_c/c/0/0/0
```

## Step 3: Create The New Release

Give the new release a new version.

=== "CLI"

    ```bash
    firecube release create 3.1.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec \
      --retain-versions \
      --note "replaces 3.0.0" \
      --yes-i-really-mean-it
    ```

    ```text
    the bucket holds a version id for each of 37 current objects
    snapshot 93164f115b7dfcc9748dc9d32fd76259b9371d6d868664bd023e01fb1eb950f4
    inventory a1cb0348e827d5ca2b3f4a863734774b61583b6cfae24941563ef53675dbf979 pins 38 object versions and 2 delete markers
    recorded release '3.1.0' at snapshot 93164f115b7dfcc9748dc9d32fd76259b9371d6d868664bd023e01fb1eb950f4
    release '3.1.0' is current
    release '3.1.0' created in run release-351f7868-60ca-4412-9e23-df29ae13bb49
    Release:      3.1.0
    Created:      2026-12-04T11:35:46+00:00
    Kind:         pinned
    Snapshot:     93164f115b7dfcc9748dc9d32fd76259b9371d6d868664bd023e01fb1eb950f4
    Inventory:    a1cb0348e827d5ca2b3f4a863734774b61583b6cfae24941563ef53675dbf979
    Artifact:     -
    Run:          release-351f7868-60ca-4412-9e23-df29ae13bb49
    Note:         replaces 3.0.0
    Metadata revisions: 0
    ```

=== "Python"

    {{ python_example("ProductRelease.create", "create-replacement-release") }}

## Step 4: Verify The New Release

=== "CLI"

    ```bash
    firecube release verify 3.1.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec
    ```

    ```text
    Release 3.1.0: intact
    versioning: unchanged
    lifecycle: unchanged
    inventory: intact
    checked: all
    ```

=== "Python"

    {{ python_example("ProductRelease.verify", "verify-replacement-release") }}

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `has no usable version id` | An object has no version identifier, because it was written before versioning. | Copy the object over itself. Run step 3 again. |
| `The lifecycle rule '…' of the bucket … expires noncurrent versions` | An enabled rule destroys the pinned versions. | Disable the rule, or limit it to another prefix. Run step 3 again. |
| `Release '3.1.0' exists and records …` | The version has a record. | Choose another version. See [Repeat Or Resume A Release](repeat-or-resume-a-release.md). |

## What's Next

- **Next task:** [Export A Pinned Release](export.md) copies the pinned bytes to an artifact, so a bucket rule cannot destroy them.
- **Task:** [Create A Pinned Release](create-a-pinned-release.md) lists the requirements of the bucket.
- **Concept:** [Pinned Releases](../../concepts/versioning/pinned-releases.md) explains why a copy of the bytes gets a new version identifier.
