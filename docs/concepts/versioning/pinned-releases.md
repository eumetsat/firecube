# Pinned Releases

Operators read this page to learn what a pinned release keeps and what it needs from the bucket.

A pinned release names a state of a product on a versioned S3 bucket. It copies no bytes. It records the version id of every object, and the bucket keeps the bytes.

## The Contract Of A Pinned Release

A pinned release holds only while the bucket keeps the recorded object versions. Firecube cannot stop a deletion of a version. A lost version breaks the release for good, because a copy of the same bytes gets a new version id.

The figure follows one object key through four events. The release pins one version id. A new write moves the live cube on, and the pinned version stays readable. A deleted version stays lost, even after someone copies the bytes back.

<figure markdown="span">
  ![A pinned release records the version id of each object. A new write leaves the pinned version readable. A deleted version stays lost.](../../assets/images/firecube-versions-pinned.svg){ width="820" }
  <figcaption markdown="span">One key in a versioned bucket: the pin, a new write and a deletion.</figcaption>
</figure>

A pinned release binds a version name to a coherent snapshot, as a copied release does. [Releases](releases.md) explains the binding. The inventory differs. It lists version ids instead of digests.

### Example: Create A Pinned Release

The example uses a product on a versioned S3 bucket. The command creates the release `3.0.0`:

```bash
firecube release create 3.0.0 \
  --target s3://my-bucket/products/MY_PRODUCT.zarr \
  --storage-driver fsspec \
  --retain-versions \
  --yes-i-really-mean-it
```

The command exits with status 0. The line `Kind` shows `pinned`, and the line `Artifact` shows no artifact:

```text
no plugin resolved, version attribute not checked
the bucket holds a version id for each of 13 current objects
snapshot 57ca9acb205698a3e88b3b19ba3f1b75327579b06fa48eec53500f83e50afe17
inventory 8d43bf26259e93aabd9ea7c2540f11815e3f1c3488ecc9e0c57cf22911a5b71a pins 20 object versions and 1 delete markers
recorded release '3.0.0' at snapshot 57ca9acb205698a3e88b3b19ba3f1b75327579b06fa48eec53500f83e50afe17
release '3.0.0' is current
release '3.0.0' created in run release-cebe6d96-10d6-4075-8fea-717dd26d6a5f
Release:      3.0.0
Created:      2026-12-03T15:17:53+00:00
Kind:         pinned
Snapshot:     57ca9acb205698a3e88b3b19ba3f1b75327579b06fa48eec53500f83e50afe17
Inventory:    8d43bf26259e93aabd9ea7c2540f11815e3f1c3488ecc9e0c57cf22911a5b71a
Artifact:     -
Run:          release-cebe6d96-10d6-4075-8fea-717dd26d6a5f
Note:         -
Metadata revisions: 0
```

## The Requirements Of A Pinned Release

Firecube verifies these requirements before it writes anything:

- The product is on S3 and uses the `fsspec` storage driver. The `obstore` driver cannot list object versions.
- The bucket has versioning enabled. Firecube refuses a suspended or absent versioning.
- No enabled lifecycle rule expires noncurrent versions under the prefix of the product.
- Firecube can read the lifecycle of the bucket. This needs the permission `s3:GetLifecycleConfiguration`.
- Every current object has a version id. An object from before versioning has none.

## The Tools Of A Pinned Release

Three tools work with a pinned release. `release verify` sends one request for each pinned version, and `--sample` tests a subset. `release export` copies the pinned bytes to an artifact before a bucket rule destroys them. `Product.release.open_store` reads the pinned bytes from Python without a copy.

A pinned release also pins a source for a rechunk. [Rechunk Gates](../zarr-products/rechunk-gates.md) explains the pin.

## The Experimental Status

The option `--retain-versions` is experimental.

!!! note "Limits"
    A pinned release keeps no bytes. It holds only while the bucket keeps the object versions.

    The lifecycle verification looks at the expiry of noncurrent versions only. It does not detect a rule that moves versions to an archive storage class.

    A pinned release cannot be the base of an incremental archive. It records no digest inventory.

    A product that you restore from an exported artifact is not an independent copy. Its release still pins the versions of the source.

## Next Steps

- **Task:** [Create A Release](../../operations/releases/create.md#retain-as-object-versions) pins the object versions of a product.
- **Task:** [Export A Pinned Release](../../operations/releases/export.md) copies the pinned bytes to an artifact.
- **Task:** [Read A Pinned Release From Python](../../operations/releases/read-a-pinned-release.md) reads the pinned bytes without a copy.
- **Next concept:** [Releases](releases.md) explains the copied release.
- **Reference:** [Inventories](../../reference/control-plane-spec.md#inventories-releasesinventories) specifies the pinned inventory.
