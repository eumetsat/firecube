# Export A Pinned Release

Operators use `firecube release export` to copy the objects of a pinned release to a new artifact before a bucket rule destroys them.

The command reads each object at the version identifier that the release pins. An object that was removed or overwritten since the release still exports its released bytes.

## Prerequisites

- Make sure that the release is pinned. A copied release holds its bytes in its
  artifact already. See [Releases](../../concepts/versioning/releases.md#the-content-of-a-release).
- Use an S3 product and `--storage-driver fsspec`. The `obstore` driver cannot
  read an object by version.
- Choose a destination where nothing exists.

## Export The Release

```bash
firecube release export 3.0.0 \
  --target "s3://my-bucket/products/MY_PRODUCT.zarr" \
  --output "file:///data/releases/MY_PRODUCT-3.0.0.zip"
```

`--output` takes the same two forms as `release create`. See
[Create A Copied Release](create.md#create-a-copied-release). Expected output:

```text
release '3.0.0' pins its objects in inventory 467f223e232b3325…
artifact file:///data/releases/MY_PRODUCT-3.0.0.zip holds 15 objects, checked; 3268 bytes copied
Release:      3.0.0
Artifact:     file:///data/releases/MY_PRODUCT-3.0.0.zip
Objects:      15, checked
Bytes copied: 3268
```

With `-f json`, the keys are `version`, `artifact`, `objects` and `bytes_copied`.

The command hashes every object as it reads it. It verifies the artifact against
those digests before it exits 0. It writes nothing into the cube, takes no claim
and does not change the release record.

A zip export copies the objects to a sibling directory first, so it needs their
space twice.

A product that you restore from the exported artifact is not an independent copy.
Its release still pins the version identifiers of the source. `release verify`
there reports the pins as lost, or refuses the driver.

## Failure Recovery

| Symptom | Meaning | Recovery |
|---|---|---|
| `Release '…' is copied` (exit 1) | The release has no pins. The refusal names its artifact. | Use that artifact. |
| `Something exists at …` (zip artifact) or `the destination … is not empty` (store artifact) | Something exists at the destination. | Choose a new path, or remove the old artifact. |
| `the storage driver … cannot read an object by version` | The command used the `obstore` driver. | Run the command with `--storage-driver fsspec`. |
| `pins no root zarr.json` or `pins the key firecube-archive.json` (zip artifact) | A zip artifact cannot hold the release. | Name a directory or an `s3://` prefix in `--output`. |
| `… is gone, so the object it pins is lost` | A pinned version no longer exists. The export fails and removes the objects that it wrote. | If a marker hides the version, restore the version. If the version identifier no longer exists, see [Replace A Lost Version](verify.md#replace-a-deleted-version). Otherwise use another release. |

For `has no release`, see [List And Show Releases](list-and-show.md#failure-recovery).
For `records no product label`, see [Create A Release](create.md#failure-recovery).

## Known Limits

- A process that is killed while it exports to a zip file can leave the staging
  directory `<zip path>.*.export-partial`. Firecube does not remove it. See
  [Inspect The Release After A Kill](create.md#inspect-the-release-after-a-kill).
- A failed export to a store on local storage can leave empty directories.
- Do not run two exports to one store destination at the same time. They can
  remove keys of each other.

## Next Steps

- **Next task:** [Verify A Release](verify.md) verifies a release against its inventory.
- **Next task:** [Read A Pinned Release From Python](read-a-pinned-release.md) reads the pinned bytes without a copy.
- **Task:** [Create A Release](create.md) builds a pinned release with `--retain-versions`.
- **Task:** [Releases](index.md) lists the actions.
