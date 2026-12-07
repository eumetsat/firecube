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
  ![A release binds a version name to a frozen snapshot, an inventory and the metadata revisions. Copied and pinned releases share this shape.](../../assets/images/firecube-versions-release-light.svg#only-light){ width="820" loading=lazy }
  ![A release binds a version name to a frozen snapshot, an inventory and the metadata revisions. Copied and pinned releases share this shape.](../../assets/images/firecube-versions-release-dark.svg#only-dark){ width="820" loading=lazy }
  <figcaption markdown="span">A release locks a snapshot, an inventory and the metadata revisions. The inventory holds the sha256 or the version id of every object. `release verify` verifies later that the release still holds.</figcaption>
</figure>

### Example: Create A Copied Release

The example creates the release `1.0.0` of the product of the learning path. The output goes to one zip file:

```bash
firecube release create 1.0.0 \
  --target "file://${PWD}/out/cube.zarr" \
  --output "file://${PWD}/releases/cube-1.0.0.zip" \
  --yes-i-really-mean-it
```

The command exits with status 0. Firecube verifies the artifact against the inventory before it records the release:

```text
snapshot d77f62f35d428972f692e498582b730a74387be951f02634c3c3d03efcc90cb4
inventory 7442c5c62fa52bca62235702b083562b9b9bab115a856be964f0da3cf952d4b5 lists 32 objects
artifact file:///tmp/firecube-docs/releases/cube-1.0.0.zip holds 35 objects, checked; 35258 bytes
recorded release '1.0.0' at snapshot d77f62f35d428972f692e498582b730a74387be951f02634c3c3d03efcc90cb4
release '1.0.0' is current
release '1.0.0' created in run release-3f3d6106-caa0-4bae-bd2b-86e449e0c556
Release:      1.0.0
Created:      2026-12-04T01:53:49+00:00
Kind:         copied
Snapshot:     d77f62f35d428972f692e498582b730a74387be951f02634c3c3d03efcc90cb4
Inventory:    7442c5c62fa52bca62235702b083562b9b9bab115a856be964f0da3cf952d4b5
Artifact:     file:///tmp/firecube-docs/releases/cube-1.0.0.zip
Run:          release-3f3d6106-caa0-4bae-bd2b-86e449e0c556
Note:         -
Metadata revisions: 0
```

## The Artifact Of A Copied Release

A copied release writes the objects to an artifact. The artifact is a local `.zip` file or a Zarr store. A Zarr store can be on local disk or on S3. A zip artifact needs a Zarr v3 product.

The artifact also holds the release record, the inventory file and a pointer that names the release as current. Opening or restoring the artifact therefore shows its own release as current.

The figure lists what the zip artifact of the example holds. The 32 objects of the inventory come first. Three release documents and the archive marker follow.

<figure markdown="span">
  ![A zip artifact holds 32 objects and 4 other files.](../../assets/images/firecube-versions-artifact-light.svg#only-light){ width="820" }
  ![A zip artifact holds 32 objects and 4 other files.](../../assets/images/firecube-versions-artifact-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">The example zip artifact holds the 32 objects of the inventory, three release documents and the archive marker.</figcaption>
</figure>

A zip artifact is a full archive. Its marker has the mode `full`. `archive restore` reads it, and `archive create --since` accepts it as the base of an incremental archive. [Archives](archives.md) explains the chain.

## The Verification Of A Release

Two commands compare a release with something else. `release verify` compares the artifact with the inventory and never reads the live product. `release diff` compares a release with the live product or with another release.

A release run takes the exclusive maintenance claim of the product, so Firecube writers refuse to start. [Exclusive Maintenance](../maintenance-runs.md) explains the claim.

!!! note "Limits"
    Protect the artifact with the access controls of its storage. A changed artifact differs from its inventory, and `release verify` reports the change.

    A version names one release. Use each version once. A release names a state, and the product can still change.

    The claim stops Firecube writers only. Stop every other writer before the release.

## What's Next

- **Task:** [Create A Copied Release](../../operations/releases/create-a-copied-release.md) builds a copied release.
- **Task:** [Verify A Release](../../operations/releases/verify-a-release.md) verifies an artifact against its inventory.
- **Next concept:** [Pinned Releases](pinned-releases.md) explains a release that keeps no bytes.
- **Next concept:** [Archives](archives.md) explains how an incremental archive starts from a copied release.
- **Reference:** [Releases](../../reference/control-plane-spec.md#releases-releases) specifies the release record.
