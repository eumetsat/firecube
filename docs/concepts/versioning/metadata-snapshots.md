# Metadata Snapshots

Operators read this page to learn what a snapshot of a Zarr product holds and what it cannot restore.

A snapshot captures the metadata documents of a product at one moment. It reads no chunk. Firecube never changes a snapshot after it writes one, and no command removes one.

## The Content Of A Snapshot

A snapshot holds a byte-exact copy of each Zarr metadata document of the product. The documents are `zarr.json`, `.zgroup`, `.zarray`, `.zattrs` and `.zmetadata`. A snapshot also holds the resolved index and the slot index of the product, when they exist.

A snapshot holds no chunk bytes. A chunk can change while every document stays the same.

The figure shows `snapshot take` copying the documents into `.firecube/metadata/`. The chunks stay in the cube. `snapshot diff` and `snapshot restore` work on these copies.

<figure markdown="span">
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-snapshot-light.png"><img src="../../../assets/images/firecube-versions-snapshot-light.gif#only-light" alt="snapshot take copies the metadata documents of a Zarr cube into .firecube/metadata/. The chunks are not copied." width="1040" height="524" loading="lazy"></picture>
  <picture><source media="(prefers-reduced-motion: reduce)" srcset="../../../assets/images/firecube-versions-snapshot-dark.png"><img src="../../../assets/images/firecube-versions-snapshot-dark.gif#only-dark" alt="snapshot take copies the metadata documents of a Zarr cube into .firecube/metadata/. The chunks are not copied." width="1040" height="524" loading="lazy"></picture>
  <figcaption markdown="span">`snapshot take` copies the metadata documents into `.firecube/metadata/`. The chunks stay in the cube. `snapshot diff` compares two snapshots. `snapshot restore` puts the metadata back.</figcaption>
</figure>

Firecube writes snapshots to `.firecube/metadata/`. The directory stores each document once, so snapshots of an unchanged product share their objects.

### Example: Read A Snapshot

The example reads the newest snapshot of a small product. The product holds one array and two coordinate arrays:

```bash
firecube snapshot show latest --target file:///tmp/vr/MY_PRODUCT.zarr
```

The command exits with status 0. Each document line shows the path, the document kind, the size and the start of the digest:

```text
Snapshot:     8be76bc90cb2d6083b868c3f229cbb4e1fe170fe0edf2d89805fd1b51c276125
Parent:       -
Manifest:     ebef54d68ef4209d54fffd0c339da427ad103661d88e9980914b310fb8abb94d
Taken:        2026-12-03T15:18:11+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    none
Documents:    4
  temperature/zarr.json  v3_array  721 B  sha256:120b70e7c808
  time/zarr.json  v3_array  652 B  sha256:cd19248ed5b6
  x/zarr.json  v3_array  649 B  sha256:c69c58a0ad78
  zarr.json  v3_group  66 B  sha256:36615682d5be
```

## The Consistency Of A Snapshot

Every snapshot has a consistency. The line `Consistency` in the example shows `observation`. `snapshot take` always makes an observation. An observation takes no claim, so a running writer can make it mix states.

A snapshot that a maintenance run takes is `coherent`. The run holds the exclusive maintenance claim while it reads. `zarr metadata set`, `zarr metadata apply`, `snapshot restore` and `release create` make coherent snapshots.

The figure follows two snapshots while a writer changes the documents. The observation reads one document before the change and the next after it. The coherent snapshot reads under the claim, so Firecube refuses the writer.

<figure markdown="span">
  ![An observation snapshot reads one document before a writer's change and the next after it, so it mixes two states. A coherent snapshot reads under the exclusive claim and holds one state.](../../assets/images/firecube-versions-consistency.svg){ width="820" }
  <figcaption markdown="span">An observation mixes two states while a writer edits. A coherent snapshot reads under the claim and holds one state. The claim stops Firecube writers. It does not stop other processes.</figcaption>
</figure>

## The Uses Of A Snapshot

A snapshot serves four needs:

- `snapshot diff` shows which documents and attributes differ between two snapshots.
- `snapshot restore` puts the documents of a snapshot back. A Zarr metadata revision takes a coherent snapshot first, so a restore undoes it.
- A snapshot with an inventory pins a source during a rechunk. [Digest Inventories](digest-inventories.md) explains the inventory.
- A release names a coherent snapshot. [Releases](releases.md) explains the release.

A restore refuses a snapshot when the data layout changed since Firecube took it. A layout change is a changed shape, chunk grid, codec, data type, fill value or node.

!!! note "Limits"
    A restore puts metadata back and never restores a chunk. A chunk that changed after the snapshot stays as it is.

    A snapshot from `snapshot take` can mix states when a writer runs. Restore a coherent snapshot where you can.

## Next Steps

- **Task:** [Take A Snapshot](../../operations/snapshots/take.md) captures the metadata documents of a product.
- **Task:** [Restore A Snapshot](../../operations/snapshots/restore.md) puts the documents of a snapshot back.
- **Next concept:** [Digest Inventories](digest-inventories.md) explains the list that a snapshot can name with `--inventory`.
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) explains the claim that makes a snapshot coherent.
- **Reference:** [Metadata Snapshots](../../reference/control-plane-spec.md#metadata-snapshots-metadata) specifies the files of a snapshot.
