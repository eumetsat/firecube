# Inventories

Operators read this page to learn what a digest inventory lists, which commands write one and what it proves.

A digest inventory is the list that lets Firecube detect a changed byte. Three commands write one: `snapshot take --inventory`, `release create` and `archive create`.

## The Content Of An Inventory

An inventory lists the key, the size and the sha256 digest of each object of the product. It also lists the files under `.firecube/`. It leaves out the claims, `schema.json`, the guard files and the temporary objects of the writers.

The figure shows one inventory row for each object of the cube. Each row holds the key, the size and the digest.

<figure markdown="span">
  ![An inventory lists the key, the size and the sha256 digest of every object of a cube. Each chunk has one row.](../../assets/images/firecube-versions-inventory-rows-light.svg#only-light){ width="820" loading=lazy }
  ![An inventory lists the key, the size and the sha256 digest of every object of a cube. Each chunk has one row.](../../assets/images/firecube-versions-inventory-rows-dark.svg#only-dark){ width="820" loading=lazy }
  <figcaption markdown="span">`snapshot take --inventory` reads every chunk. Each row holds the key, the size and the sha256.</figcaption>
</figure>

Firecube writes an inventory once to `.firecube/releases/inventories/` and never changes it. The directory name says releases, but snapshots and archives write there too. The file name is the digest of the file.

### Example: Take A Snapshot With An Inventory

The example takes a snapshot of the product of the learning path and records an inventory with it:

```bash
firecube snapshot take --target "file://${PWD}/out/cube.zarr" --inventory
```

The command exits with status 0. The line `Inventory` names the new inventory. A snapshot without `--inventory` shows `none` there:

```text
Snapshot:     688c0a9a8e71d87a145344c497724aef99365b7b34598bdb51f725260c1f99a6
Parent:       84505ceb7a057865e267c49e0f97220286bcfd75bdc0f86fbf1c9bb643a2ef79
Manifest:     7b4bca350c922185ddbe59be340c00a7e152f20edcf7be693e6bd23645c93969
Taken:        2026-12-04T01:53:48+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    91cc88af3ff669de1c993790dbc27bddce095f8a613914dacba00715c882d3ec
```

## The Cost Of An Inventory

An inventory reads every object of the product, chunks included. The run time grows with the size of the store. The command hashes each object in blocks.

## The Writers Of An Inventory

Each command names the inventory in a different place. The figure shows the one inventory directory and the three records that point to it.

<figure markdown="span">
  ![One inventories directory. A snapshot record names a file only with --inventory. A release record and an archive marker always name one.](../../assets/images/firecube-versions-where-light.svg#only-light){ width="820" }
  ![One inventories directory. A snapshot record names a file only with --inventory. A release record and an archive marker always name one.](../../assets/images/firecube-versions-where-dark.svg#only-dark){ width="820" }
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

An inventory records keys, sizes and digests. It shows that a chunk changed. A release artifact or an archive holds the chunk bytes.

A pinned release writes an inventory of object version ids instead of digests. [Pinned Releases](pinned-releases.md) explains it.

!!! note "Limits"
    An inventory is coherent only while every other process leaves the product alone.

    Inventory construction lists objects and reads their bytes at different times. Keep every writer stopped until it finishes.

## What's Next

- **Task:** [Take A Snapshot](../../operations/snapshots/take.md) records an inventory with a snapshot.
- **Next concept:** [Releases](releases.md) explains how a release verifies its artifact against an inventory.
- **Next concept:** [Archives](archives.md) explains how an incremental archive compares two inventories.
- **Next concept:** [Rechunk Gates](../zarr-products/rechunk-gates.md) explains how a rechunk uses an inventory as a pin.
- **Reference:** [Inventories](../../reference/control-plane-spec.md#inventories-releasesinventories) specifies the file and its keys.
