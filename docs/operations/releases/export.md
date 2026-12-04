# Export A Pinned Release

Operators use this task to copy the objects of a pinned release to a new artifact before a bucket rule destroys them. After it, a zip file holds the bytes that the release pinned.

## Before You Begin

- Make sure that the release is pinned. A copied release holds its bytes in its artifact already. See [Releases](../../concepts/versioning/releases.md#the-content-of-a-release).
- Use an S3 product and `--storage-driver fsspec`. The `obstore` driver cannot read an object by version.
- Choose a destination that does not exist.

The command reads each object at the version identifier that the release pins. An object that someone deleted or overwrote since the release still exports its released bytes. The command copies those bytes to the output and leaves the cube and the release record unchanged. It takes no claim.

The examples run in the directory of the learning path, `/tmp/firecube-docs` or any directory built the same way. The product is `s3://firecube-docs/products/quickstart_plugin_out.zarr`. The release `3.0.0` is pinned.

## Step 1: Export The Release

`--output` takes the forms of `release create`. A `.zip` URI writes one local zip file. Any other URI writes a plain Zarr store. The command hashes every object as it reads it.

=== "CLI"

    ```bash
    firecube release export 3.0.0 \
      --target s3://firecube-docs/products/quickstart_plugin_out.zarr \
      --storage-driver fsspec \
      --output "file://${PWD}/releases/quickstart_plugin-3.0.0.zip"
    ```

    ```text
    release '3.0.0' pins its objects in inventory 289c4fdc06b91dc7c756de356e99a490eedaf9d27a1c53a5f74689c9a1c749c3
    artifact file:///tmp/firecube-docs/releases/quickstart_plugin-3.0.0.zip holds 33 objects, checked; 16432 bytes copied
    Release:      3.0.0
    Artifact:     file:///tmp/firecube-docs/releases/quickstart_plugin-3.0.0.zip
    Objects:      33, checked
    Bytes copied: 16432
    ```

=== "Python"

    {{ python_example("ProductRelease.export", "export-pinned-release") }}

A zip export copies the objects to a sibling directory first. It needs the space of the objects twice.

## Step 2: Inspect The Artifact

The command verifies the artifact against the digests before it exits 0. Read the header of the zip file to see what it holds.

```bash
firecube archive info --archive "file://${PWD}/releases/quickstart_plugin-3.0.0.zip"
```

```text
Path:           /tmp/firecube-docs/releases/quickstart_plugin-3.0.0.zip
Format:         zip
Size:           0.03 MB
Entries:        34
Mode:           full
Version:        3.0.0
Previous release: -
Previous backup URI: -
Deleted keys:   0
Groups:         (root), default
Control-plane:  present

Group: default
  Variables:
    firecube_timestamp_state: shape=[4] dtype=uint8 chunks=[4] codec=zstd
    humidity_pct: shape=[4, 2, 3] dtype=float64 chunks=[4, 2, 3] codec=zstd
    latitude: shape=[2] dtype=float64 chunks=[2] codec=zstd
    longitude: shape=[3] dtype=float64 chunks=[3] codec=zstd
    temperature_c: shape=[4, 2, 3] dtype=float64 chunks=[4, 2, 3] codec=zstd
    timestamp: shape=[4] dtype=int64 chunks=[4] codec=zstd
```

A product that you restore from the artifact is not an independent copy. Its release still pins the version identifiers of the source bucket.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Release '…' is copied` (exit 1) | The release has no pins. The refusal names its artifact. | Use that artifact. |
| `Something exists at …; an artifact never replaces a file.` (exit 1) | A file exists at the destination. | Choose a new path, or delete the old artifact. |
| `the storage driver obstore cannot read an object by version` (exit 1) | The command used the `obstore` driver. | Add `--storage-driver fsspec`. |
| `… is gone, so the object it pins is lost` (exit 1) | A pinned version no longer exists. The export fails and deletes the objects that it wrote. | If a marker hides the version, restore the version. Otherwise see [Replace A Deleted Version](replace-a-deleted-version.md). |
| `pins no root zarr.json` or `pins the key firecube-archive.json` | A zip artifact cannot hold the release. | Name a directory or an `s3://` prefix in `--output`. |

A kill during a zip export can leave the directory `<zip path>.<id>.export-partial`. Firecube does not delete it. Make sure that no export writes to the destination. Then delete the directory.

## What's Next

- **Next task:** [Verify A Release](verify-a-release.md) verifies the pins of a release.
- **Next task:** [Read A Pinned Release From Python](read-a-pinned-release.md) reads the pinned bytes without a copy.
- **Concept:** [Pinned Releases](../../concepts/versioning/pinned-releases.md) explains the contract of a pinned release.
