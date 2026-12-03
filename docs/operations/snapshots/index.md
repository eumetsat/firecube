# Snapshots

Operators use `firecube snapshot` to record, compare and restore the metadata of a Zarr product.

[Metadata Snapshots](../../concepts/versioning/metadata-snapshots.md) explains what a snapshot holds, what it cannot restore and what its consistency means. The [Control-Plane Spec](../../reference/control-plane-spec.md#metadata-snapshots-metadata) describes the layout of `.firecube/metadata/`.

## Prerequisites

These prerequisites hold for every page of this chapter.

- Stop every writer of the product before `snapshot take` or `snapshot restore`. A writer that runs during the command can make the result mix states. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the store records a product label. If it records none, run `firecube adopt` on it first. See [Product Label](../../concepts/product-label.md).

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

- **Next task:** [Take A Snapshot](take.md) captures the metadata documents of a product.
- **Task:** [Change Zarr Metadata](../zarr/change-metadata.md) changes attributes and gives a coherent snapshot of the state before the change.
- **Task:** [Zarr Products](../zarr/index.md) helps you choose the command for a finished Zarr product.
- **Task:** [Releases](../releases/index.md) binds a coherent snapshot to a version name.
- **Task:** [Maintenance Operations](../maintenance/index.md) gives an overview of the command groups.
