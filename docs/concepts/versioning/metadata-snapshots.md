# Metadata Snapshots

Operators read this page to learn what a snapshot of a Zarr product holds and what it cannot restore.

A snapshot captures the metadata documents of a product at one moment. It reads the documents only. Firecube writes each snapshot once and never changes it.

## The Content Of A Snapshot

A snapshot holds a byte-exact copy of each Zarr metadata document of the product. The documents are `zarr.json`, `.zgroup`, `.zarray`, `.zattrs` and `.zmetadata`. A snapshot also holds the resolved index and the slot index of the product, when they exist.

A snapshot records the metadata documents only. A chunk can change while every document stays the same.

The figure shows `snapshot take` copying the documents into `.firecube/metadata/`. The chunks stay in the cube. `snapshot diff` and `snapshot restore` work on these copies.

<figure markdown="span">
  ![snapshot take copies the metadata documents of a Zarr cube into .firecube/metadata/. The chunks are not copied.](../../assets/images/firecube-versions-snapshot-light.svg#only-light){ width="820" loading=lazy }
  ![snapshot take copies the metadata documents of a Zarr cube into .firecube/metadata/. The chunks are not copied.](../../assets/images/firecube-versions-snapshot-dark.svg#only-dark){ width="820" loading=lazy }
  <figcaption markdown="span">`snapshot take` copies the metadata documents into `.firecube/metadata/`. The chunks stay in the cube. `snapshot diff` compares two snapshots. `snapshot restore` puts the metadata back.</figcaption>
</figure>

Firecube writes snapshots to `.firecube/metadata/`. The directory stores each document once, so snapshots of an unchanged product share their objects.

### Example: Read A Snapshot

The example reads the newest snapshot of the product of the learning path. The product holds six arrays in one group:

```bash
firecube snapshot show latest --target "file://${PWD}/out/cube.zarr"
```

The command exits with status 0. Each document line shows the path, the document kind, the size and the start of the digest:

```text
Snapshot:     84505ceb7a057865e267c49e0f97220286bcfd75bdc0f86fbf1c9bb643a2ef79
Parent:       -
Manifest:     7b4bca350c922185ddbe59be340c00a7e152f20edcf7be693e6bd23645c93969
Taken:        2026-12-04T01:53:47+00:00
Consistency:  observation
Trigger:      cli
Run:          -
Inventory:    none
Documents:    8
  default/firecube_timestamp_state/zarr.json  v3_array  735 B  sha256:8106893da742
  default/humidity_pct/zarr.json  v3_array  768 B  sha256:0dcbbc12d79c
  default/latitude/zarr.json  v3_array  698 B  sha256:2738762c6c97
  default/longitude/zarr.json  v3_array  699 B  sha256:3b5c017a0843
  default/temperature_c/zarr.json  v3_array  768 B  sha256:0dcbbc12d79c
  default/timestamp/zarr.json  v3_array  737 B  sha256:5d2013233c52
  default/zarr.json  v3_group  118 B  sha256:8183741169fe
  zarr.json  v3_group  66 B  sha256:36615682d5be
```

## The Consistency Of A Snapshot

Every snapshot has a consistency. The line `Consistency` in the example shows `observation`. `snapshot take` always makes an observation. An observation takes no claim, so a running writer can make it mix states.

A snapshot that a maintenance run takes is `coherent`. The run holds the exclusive maintenance claim while it reads. These commands make coherent snapshots:

- `zarr metadata set` and `zarr metadata apply`
- `snapshot restore`
- `release create`
- `zarr upgrade` and `zarr rechunk`

The figure follows two snapshots while a writer changes the documents. The observation reads one document before the change and the next after it. The coherent snapshot reads under the claim, so Firecube refuses the writer.

<figure markdown="span">
  ![An observation mixes two states when a writer changes a document between reads. A coherent snapshot holds one state.](../../assets/images/firecube-versions-consistency-light.svg#only-light){ width="820" }
  ![An observation mixes two states when a writer changes a document between reads. A coherent snapshot holds one state.](../../assets/images/firecube-versions-consistency-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">An observation mixes two states while a writer edits. A coherent snapshot reads under the claim and holds one state. The claim stops Firecube writers. Stop every other writer yourself.</figcaption>
</figure>

## The Uses Of A Snapshot

A snapshot serves four needs:

- `snapshot diff` shows which documents and attributes differ between two snapshots.
- `snapshot restore` puts the documents of a snapshot back. A Zarr metadata revision takes a coherent snapshot first, so a restore undoes it.
- A snapshot with an inventory pins a source during a rechunk. [Inventories](inventories.md) explains the inventory.
- A release names a coherent snapshot. [Releases](releases.md) explains the release.

A restore refuses a snapshot when the data layout changed since Firecube took it. A layout change is a changed Zarr format, node, shape, data type, chunk layout, codec or fill value.

!!! note "Limits"
    A restore puts metadata back and never restores a chunk. A chunk that changed after the snapshot stays as it is.

    A snapshot from `snapshot take` can mix states when a writer runs. Restore a coherent snapshot where you can.

## What's Next

- **Task:** [Take A Snapshot](../../operations/snapshots/take.md) captures the metadata documents of a product.
- **Task:** [Restore A Snapshot](../../operations/snapshots/restore.md) puts the documents of a snapshot back.
- **Next concept:** [Inventories](inventories.md) explains the list that a snapshot can name with `--inventory`.
- **Next concept:** [Exclusive Maintenance](../maintenance-runs.md) explains the claim that makes a snapshot coherent.
- **Reference:** [Metadata Snapshots](../../reference/control-plane-spec.md#metadata-snapshots-metadata) specifies the files of a snapshot.
