# Releases

Operators read this page to learn what a release names and how a copied release keeps a state.

A release binds a version name that you choose to one verified state of a product. Firecube verifies the release before it records it. The record never changes. The product can take new data afterwards, and the release keeps its own snapshot and inventory.

## The Content Of A Release

A release binds the version name to three things:

- a coherent snapshot of the metadata documents
- a digest inventory of the objects of the product
- the Zarr metadata revisions that the product applied up to then

A release has one of two kinds. A copied release keeps the objects. A pinned release keeps only object version ids, and [Pinned Releases](pinned-releases.md) explains it. `--output` makes a copied release.

The figure shows the three parts of a release and the two kinds. The record never changes while the live cube takes new data. `release verify` compares the artifact or the pins with the inventory, never the live cube.

<figure markdown="span">
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-release-light.png"><img src="../../../assets/images/firecube-versions-release-light.gif#only-light" alt="A release binds a version name to a frozen snapshot, an inventory and the metadata revisions. It is copied or pinned, and release verify verifies it against its inventory." width="1040" height="524" loading="lazy"></picture>
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-release-dark.png"><img src="../../../assets/images/firecube-versions-release-dark.gif#only-dark" alt="A release binds a version name to a frozen snapshot, an inventory and the metadata revisions. It is copied or pinned, and release verify verifies it against its inventory." width="1040" height="524" loading="lazy"></picture>
  <figcaption markdown="span">A release locks a snapshot, an inventory and the metadata revisions. The inventory holds the sha256 or the version id of every object. `release verify` verifies later that the release still holds.</figcaption>
</figure>

### Example: Create A Copied Release

The example creates the release `1.0.0` of a small product. The output goes to one zip file:

```bash
firecube release create 1.0.0 \
  --target file:///tmp/vr/MY_PRODUCT.zarr \
  --output file:///tmp/vr/releases/MY_PRODUCT-1.0.0.zip \
  --yes-i-really-mean-it
```

The command exits with status 0. Firecube verifies the artifact against the inventory before it records the release:

```text
no plugin resolved, version attribute not checked
snapshot ca811fff92713447ea1007a6756268d97851aadb1d93718b6d18b47d1dc3d924
inventory d2556f938e5fdd25a783cf83c83e5f7574686accb62f579b8486975d9b97eeae lists 22 objects
artifact file:///tmp/vr/releases/MY_PRODUCT-1.0.0.zip holds 25 objects, checked; 21686 bytes
recorded release '1.0.0' at snapshot ca811fff92713447ea1007a6756268d97851aadb1d93718b6d18b47d1dc3d924
release '1.0.0' is current
release '1.0.0' created in run release-cdf56f21-bc3a-465a-bcff-0b6ebb885037
Release:      1.0.0
Created:      2026-12-03T15:18:13+00:00
Kind:         copied
Snapshot:     ca811fff92713447ea1007a6756268d97851aadb1d93718b6d18b47d1dc3d924
Inventory:    d2556f938e5fdd25a783cf83c83e5f7574686accb62f579b8486975d9b97eeae
Artifact:     file:///tmp/vr/releases/MY_PRODUCT-1.0.0.zip
Run:          release-cdf56f21-bc3a-465a-bcff-0b6ebb885037
Note:         -
Metadata revisions: 0
```

## The Artifact Of A Copied Release

A copied release writes the objects to an artifact. The artifact is a local `.zip` file or a Zarr store. A Zarr store can be on local disk or on S3. A zip artifact needs a Zarr v3 product.

The artifact also holds the release record, the inventory file and a pointer that names the release as current. Opening or restoring the artifact therefore shows its own release as current.

The figure lists what the zip artifact of the example holds. The 22 objects of the inventory come first. Three release documents and the archive marker follow.

<figure markdown="span">
  ![A copied release zip holds the 22 objects of its inventory. It also holds the release record, the inventory file, the current pointer and an archive marker with mode full.](../../assets/images/firecube-versions-artifact.svg){ width="820" }
  <figcaption markdown="span">The example zip artifact holds the 22 objects of the inventory, three release documents and the archive marker.</figcaption>
</figure>

A zip artifact is a full archive. Its marker has the mode `full`. `archive restore` reads it, and `archive create --since` accepts it as the base of an incremental archive. [Archives](archives.md) explains the chain.

## The Verification Of A Release

Two commands compare a release with something else. `release verify` compares the artifact with the inventory and never reads the live product. `release diff` compares a release with the live product or with another release.

A release run takes the exclusive maintenance claim of the product, so Firecube writers refuse to start. [Exclusive Maintenance](../maintenance-runs.md) explains the claim.

!!! note "Limits"
    Firecube does not make an artifact immutable. A changed artifact no longer equals its inventory, and `release verify` reports the change.

    A version names one release. You use each version once. A release names a state. It does not stop the product from changing.

    A process outside Firecube can write to the product during a release. The claim does not exclude it.

## Next Steps

- **Task:** [Create A Release](../../operations/releases/create.md) builds a copied or a pinned release.
- **Task:** [Verify A Release](../../operations/releases/verify.md) verifies an artifact against its inventory.
- **Next concept:** [Pinned Releases](pinned-releases.md) explains a release that keeps no bytes.
- **Next concept:** [Archives](archives.md) explains how an incremental archive starts from a copied release.
- **Reference:** [Releases](../../reference/control-plane-spec.md#releases-releases) specifies the release record.
