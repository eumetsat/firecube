# Pinned Releases

Operators read this page to learn what a pinned release keeps and what it needs from the bucket.

A pinned release names a state of a product on a versioned S3 bucket. It records the version id of every object, and the bucket keeps the bytes.

## The Contract Of A Pinned Release

A pinned release holds only while the bucket keeps the recorded object versions. A deletion of a version passes through Firecube unchecked. A lost version breaks the release for good, because a copy of the same bytes gets a new version id.

The figure follows one object key through four events. The release pins one version id. A new write moves the live cube on, and the pinned version stays readable. A deleted version stays lost, even after someone copies the bytes back.

<figure markdown="span">
  ![A pinned release records the version id of each object. A new write leaves the pinned version readable. A deleted version stays lost.](../../assets/images/firecube-versions-pinned-light.svg#only-light){ width="820" }
  ![A pinned release records the version id of each object. A new write leaves the pinned version readable. A deleted version stays lost.](../../assets/images/firecube-versions-pinned-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">One key in a versioned bucket: the pin, a new write and a deletion.</figcaption>
</figure>

A pinned release binds a version name to a coherent snapshot, as a copied release does. [Releases](releases.md) explains the binding. The inventory differs. It lists version ids instead of digests.

### Example: Create A Pinned Release

The example uses a product on a versioned S3 bucket. The command creates the release `3.0.0`:

```bash
firecube release create 3.0.0 \
  --target "s3://my-bucket/products/cube.zarr" \
  --storage-driver fsspec \
  --retain-versions \
  --yes-i-really-mean-it
```

The command exits with status 0. The line `Kind` shows `pinned`, and the line `Artifact` shows no artifact:

```text
the bucket holds a version id for each of 20 current objects
snapshot c73a86353eb363331cf7bbae40aba6230b943879bbea420f0b81b6e099bb730d
inventory a9220f70feb17cf971797a6c03d6edb7c9c5490720f9023a375d357e039d8f1b pins 30 object versions and 1 delete markers
recorded release '3.0.0' at snapshot c73a86353eb363331cf7bbae40aba6230b943879bbea420f0b81b6e099bb730d
release '3.0.0' is current
release '3.0.0' created in run release-c34b3921-6c33-41db-b19b-0e0e6965880e
Release:      3.0.0
Created:      2026-12-04T01:54:24+00:00
Kind:         pinned
Snapshot:     c73a86353eb363331cf7bbae40aba6230b943879bbea420f0b81b6e099bb730d
Inventory:    a9220f70feb17cf971797a6c03d6edb7c9c5490720f9023a375d357e039d8f1b
Artifact:     -
Run:          release-c34b3921-6c33-41db-b19b-0e0e6965880e
Note:         -
Metadata revisions: 0
```

## The Requirements Of A Pinned Release

Firecube verifies these requirements before it writes anything:

- The product is on S3 and uses the `fsspec` storage driver. Only the `fsspec` driver lists object versions.
- The bucket has versioning enabled. Firecube refuses a bucket with suspended or absent versioning.
- Every enabled lifecycle rule leaves the noncurrent versions under the prefix of the product in place.
- Firecube can read the lifecycle of the bucket. This needs the permission `s3:GetLifecycleConfiguration`.
- Every current object has a version id. Firecube refuses an object from before versioning, because it lacks a version id.

## The Tools Of A Pinned Release

Three tools work with a pinned release. `release verify` sends one request for each pinned version, and `--sample` tests a subset. `release export` copies the pinned bytes to an artifact before a bucket rule destroys them. [`Product.release.open_store`][firecube.ProductRelease.open_store] reads the pinned bytes from Python without a copy.

A pinned release also pins a source for a rechunk. [Rechunk Gates](../zarr-products/rechunk-gates.md) explains the pin.

!!! note "Limits"
    The option `--retain-versions` is experimental.

    A pinned release holds only while the bucket keeps the object versions.

    The lifecycle verification checks the expiry of noncurrent versions only. Check a rule that moves versions to an archive storage class yourself.

    The base of an incremental archive is a copied release in a local zip file. Use a copied release for `--since`.

    A product that you restore from an exported artifact depends on the source bucket. Its release still pins the versions of the source.

## What's Next

- **Task:** [Create A Pinned Release](../../operations/releases/create-a-pinned-release.md) pins the object versions of a product.
- **Task:** [Export A Pinned Release](../../operations/releases/export.md) copies the pinned bytes to an artifact.
- **Task:** [Read A Pinned Release From Python](../../operations/releases/read-a-pinned-release.md) reads the pinned bytes without a copy.
- **Next concept:** [Releases](releases.md) explains the copied release.
- **Reference:** [Inventories](../../reference/control-plane-spec.md#inventories-releasesinventories) specifies the pinned inventory.
