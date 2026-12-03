# Digest Inventories

Operators read this page to learn what a digest inventory lists, which commands write one and what it proves.

A digest inventory is the list that lets Firecube detect a changed byte. Firecube has no command that writes an inventory alone. Three commands write one: `snapshot take --inventory`, `release create` and `archive create`.

## The Content Of An Inventory

An inventory lists the key, the size and the sha256 digest of each object of the product. It also lists the files under `.firecube/`. It leaves out the claims, `schema.json`, the guard files and the temporary objects of the writers.

The figure shows `snapshot take --inventory` reading every chunk. Each row holds the key, the size and the digest. A later read shows a different digest when a byte changed.

<figure markdown="span">
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-inventory-light.png"><img src="../../../assets/images/firecube-versions-inventory-light.gif#only-light" alt="The inventory lists the key, the size and the sha256 digest of every object. A changed byte shows as a different digest." width="1040" height="484" loading="lazy"></picture>
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-inventory-dark.png"><img src="../../../assets/images/firecube-versions-inventory-dark.gif#only-dark" alt="The inventory lists the key, the size and the sha256 digest of every object. A changed byte shows as a different digest." width="1040" height="484" loading="lazy"></picture>
  <figcaption markdown="span">`snapshot take --inventory` reads every chunk. Each row holds the key, the size and the sha256. A changed row shows `≠`.</figcaption>
</figure>

Firecube writes an inventory once to `.firecube/releases/inventories/` and never changes it. The directory name says releases, but snapshots and archives write there too. The file name is the digest of the file.

### Example: Take A Snapshot With An Inventory

The example takes a snapshot of a small product and records an inventory with it:

```bash
firecube snapshot take --target file:///tmp/vr/MY_PRODUCT.zarr --inventory
```

The command exits with status 0. The line `Inventory` names the new inventory. A snapshot without `--inventory` shows `none` there:

```text
Snapshot:     8642a53b403c4d7dd53e6346506820a7cf8dddc87d865fd2b8892f2e2d47af72
Parent:       8be76bc90cb2d6083b868c3f229cbb4e1fe170fe0edf2d89805fd1b51c276125
Manifest:     ebef54d68ef4209d54fffd0c339da427ad103661d88e9980914b310fb8abb94d
Taken:        2026-12-03T15:18:12+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    0a08173ef8a2801921edc1ffa64f220bc4f65b1a22a3f928015fecc9eccbcee7
```

## The Cost Of An Inventory

An inventory reads every object of the product, chunks included. The run time grows with the size of the store. The command hashes each object in blocks.

## The Writers Of An Inventory

Each command names the inventory in a different place. The figure shows the one inventory directory and the three records that point to it.

<figure markdown="span">
  ![Where the inventory files live and which record names each one. A snapshot record names an inventory only with --inventory. A release record and an archive marker always name one.](../../assets/images/firecube-versions-where.svg){ width="820" }
  <figcaption markdown="span">One inventories directory. Each command writes its own file. A snapshot record points to a file only with `--inventory`. A release record and an archive marker always point to one.</figcaption>
</figure>

- A snapshot record names it, when you pass `--inventory`.
- A release record always names it.
- The marker of an archive names it. The snapshot record of an archive does not.

## The Proof Of An Inventory

An inventory proves that a set of objects still equals the set that Firecube listed. Four commands use it:

- `release verify` compares the artifact of a copied release with the inventory.
- `archive create` compares the new archive with the inventory before it publishes the file.
- An incremental archive compares its inventory with the inventory of its predecessor.
- A rechunk hashes its source again and compares the digests with the pin.

An inventory keeps no bytes. It shows that a chunk changed, and it cannot give the chunk back.

The figure shows one chunk that changes while the snapshot stays identical. The inventory exposes the change. It holds a digest and no data.

<figure markdown="span">
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-gap-light.png"><img src="../../../assets/images/firecube-versions-gap-light.gif" alt="One chunk changes and the metadata snapshot stays identical. The inventory shows the changed digest and cannot give the chunk back." width="1040" height="524" loading="lazy"></picture>
  <figcaption markdown="span">One chunk changes and the snapshot stays identical. The inventory row shows `≠`. The inventory holds digests, never bytes.</figcaption>
</figure>

A pinned release writes an inventory of object version ids instead of digests. [Pinned Releases](pinned-releases.md) explains it.

!!! note "Limits"
    An inventory is coherent only while no other process writes to the product. Firecube does not enforce this.

    No storage backend lists a prefix atomically. A write between the first and the last listed object makes the inventory incoherent.

## Next Steps

- **Task:** [Take A Snapshot](../../operations/snapshots/take.md#take-a-snapshot-with-an-inventory) records an inventory with a snapshot.
- **Next concept:** [Releases](releases.md) explains how a release verifies its artifact against an inventory.
- **Next concept:** [Archives](archives.md) explains how an incremental archive compares two inventories.
- **Next concept:** [Rechunk Gates](../zarr-products/rechunk-gates.md) explains how a rechunk uses an inventory as a pin.
- **Reference:** [Inventories](../../reference/control-plane-spec.md#inventories-releasesinventories) specifies the file and its keys.
