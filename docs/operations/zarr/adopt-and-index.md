# Adopt And Index

This page is for operators who hold a Zarr store that Firecube did not write. After it, you can take over the store with `firecube adopt`. You can read, verify and rebuild the resolved-index record of a product with `firecube zarr index`.

## Command Behaviour

Adoption gives a foreign store a control plane and a product label. It writes no Zarr document and no chunk. It writes no resolved-index record either.

The resolved-index record holds the index of a product: its groups and the length of each axis. `ingest`, `zarr preallocate` and `zarr index rebuild` write the record. The other `zarr index` commands only read it. See [The Resolved Index](../../concepts/output-formats/zarr/resolved-index.md).

Most commands of this chapter read the product label back from the store. See [Product Label](../../concepts/product-label.md).

## Actions

The table lists the actions in the order that a reader meets them.

| Action | Command | Writes | Page |
|---|---|---|---|
| Adopt a store that Firecube did not write | `firecube adopt` | The control plane and the label | [Adopt A Foreign Store](adopt-a-foreign-store.md) |
| Adopt a store, change its metadata and compare snapshots | `firecube adopt`, `firecube zarr metadata set` | The control plane, the metadata, the snapshots | [Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md) |
| Print the resolved-index record | `firecube zarr index show` | Nothing | [Show The Resolved Index](resolved-index/show.md) |
| Verify the record against the root attributes and a plugin | `firecube zarr index verify` | Nothing | [Verify The Resolved Index](resolved-index/verify.md) |
| Write a missing record, or migrate a legacy one | `firecube zarr index rebuild` | The record, the mirror, one run | [Rebuild The Resolved Index](resolved-index/rebuild.md) |
| Recover from attrs drift or a corrupt record | `firecube zarr index rebuild` | The record, the mirror, one run | [Recover The Resolved Index](resolved-index/recover.md) |

Only `adopt` and `zarr index rebuild` write. `zarr index show` and `zarr index verify` read only and take no claim.

## Prerequisites

These prerequisites hold for every page of this chapter.

- Stop every writer of the product before a command that writes. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the store records a product label. If it records none, run `firecube adopt` first. `adopt` and `zarr index rebuild` need no recorded label.

## Next Steps

- **Task:** [Adopt A Foreign Store](adopt-a-foreign-store.md) — start here for a store that Firecube did not write
- **Task:** [Zarr Products](index.md) — choose the command for a finished Zarr product
- **Next task:** [Snapshots](../snapshots/index.md) — record the metadata of an adopted store
- **Reference:** [Index Specification Reference](../../reference/index-specification.md) — the types of `IndexSpec` and `ResolvedIndexRecord`
