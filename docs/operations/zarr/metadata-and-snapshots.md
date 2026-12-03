# Metadata And Snapshots

This page is for operators who maintain the metadata of a finished Zarr product. After it, you can choose the command that changes the metadata, captures it or refreshes its consolidated metadata image. None of them writes or moves a chunk.

## Three Jobs

A metadata change sets an attribute in a metadata document. `firecube zarr metadata set` and `firecube zarr metadata apply` do this.

A snapshot captures the metadata documents as they are. `firecube snapshot take` makes one. `firecube snapshot restore` puts one back.

A refresh rebuilds the consolidated metadata image from the live documents. `firecube zarr metadata consolidate` does this. See [Consolidated Metadata](../../concepts/zarr-products/consolidated-metadata.md).

## Actions

| Action | Command | Page |
|---|---|---|
| Change an attribute of a node | `firecube zarr metadata set` | [Change Zarr Metadata](change-metadata.md) |
| Apply a metadata revision that a plugin installs | `firecube zarr metadata apply` | [Apply A Zarr Metadata Revision](apply-a-metadata-revision.md) |
| Refresh the consolidated metadata image | `firecube zarr metadata consolidate` | [Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md) |
| Capture the metadata documents | `firecube snapshot take` | [Take A Snapshot](../snapshots/take.md) |
| List or show snapshots | `firecube snapshot list`, `firecube snapshot show` | [List And Show Snapshots](../snapshots/list-and-show.md) |
| Compare two snapshots | `firecube snapshot diff` | [Compare Two Snapshots](../snapshots/compare.md) |
| Put the documents of a snapshot back | `firecube snapshot restore` | [Restore A Snapshot](../snapshots/restore.md) |

The page [Snapshots](../snapshots/index.md) explains what a snapshot holds.

## Writing And Reading Commands

These commands write to the store: `zarr metadata set`, `zarr metadata apply`, `zarr metadata consolidate`, `snapshot take` and `snapshot restore`. `snapshot take` writes under `.firecube/` only.

These commands only read: `zarr metadata revisions`, `zarr metadata list`, `snapshot list`, `snapshot show` and `snapshot diff`. The three `snapshot` commands take no claim. The pages of `zarr metadata set` and `zarr metadata apply` cover the two `zarr metadata` commands.

## Rules That Every Writing Command Shares

- Stop every writer of the product first. See [Maintenance Operations](../maintenance/index.md#prerequisites).
- Make sure that the store records a product label. See [Product Label](../../concepts/product-label.md).
- Add `--dry-run` to preview a run. A dry run writes nothing.
- After a kill, follow [Recover Runs And Claims](../chunk-manager/recover.md).

## Next Steps

- **Next task:** [Change Zarr Metadata](change-metadata.md) changes one attribute of a finished product.
- **Task:** [Take A Snapshot](../snapshots/take.md) captures the metadata before a change.
- **Task:** [Zarr Products](index.md) helps you choose another command for a finished product.
