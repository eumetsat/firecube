# Snapshots

Use `firecube snapshot` to record the metadata of a Zarr product, to compare two records and to put a record back.

## What A Snapshot Is

A snapshot is a byte-exact copy of the Zarr metadata documents and of the control-plane documents of the product. It holds no chunk bytes. It does not prove that the chunks decode under an older metadata image.

No command removes a snapshot. A snapshot lives in the directory `.firecube/metadata/` of the store. The [Control-Plane Spec](../../../reference/control-plane-spec.md#metadata-snapshots-metadata) describes the layout of that directory.

A snapshot has a consistency. A snapshot from `snapshot take` is an `observation`. A snapshot that a maintenance run takes is `coherent`. See [Read The Consistency](take.md#read-the-consistency).

## Prerequisites

These prerequisites hold for every page of this chapter.

- Stop every writer of the product before `snapshot take` or `snapshot restore`. A writer that runs during the command can make the result mix states. See [Maintenance Operations](../../maintenance/index.md#prerequisites).
- Make sure that the store records a product label. If it records none, run `firecube adopt` on it first. See [Product Label](../../../concepts/product-label.md).

If the store records no label, the command exits 2 and writes nothing. The message reads `records no product label. Record one with firecube adopt`.

## Actions

| Action | Command | Page |
|---|---|---|
| Capture the metadata documents of a product | `firecube snapshot take` | [Take A Snapshot](take.md) |
| Record the digest of every object | `firecube snapshot take --inventory` | [Take A Snapshot](take.md#take-a-snapshot-with-an-inventory) |
| Pin a source before a rechunk | `firecube snapshot take --inventory` | [Pin A Source](take.md#pin-a-source) |
| List the snapshots of a product | `firecube snapshot list` | [List And Show Snapshots](list-and-show.md) |
| Read one snapshot | `firecube snapshot show` | [List And Show Snapshots](list-and-show.md#show-one-snapshot) |
| Compare two snapshots | `firecube snapshot diff` | [Compare Two Snapshots](compare.md) |
| Put the documents of a snapshot back | `firecube snapshot restore` | [Restore A Snapshot](restore.md) |

Only `snapshot take` and `snapshot restore` write to the store. `snapshot list`, `snapshot show` and `snapshot diff` read only and take no claim.

## Next Steps

- **[Take A Snapshot](take.md)** — capture the metadata documents of a product
- **[Change Zarr Metadata](../change-metadata.md)** — change attributes and get a coherent snapshot of the state before the change
- **[Zarr Products](../index.md)** — choose the command for a finished Zarr product
- **[Releases](../../releases/index.md)** — bind a coherent snapshot to a version name
- **[Maintenance Operations](../../maintenance/index.md)** — overview of the command groups
