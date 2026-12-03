# Zarr Products

This page is for operators who work on a Zarr product that is already written. After it, you can choose the command that changes its metadata or its layout, or that inspects and validates it.

None of the commands ingests source data. For ingestion at scale, see [Parallel Zarr Writes](../parallel-writes/index.md).

## The Subchapters

The table lists the subchapters in the order that a reader meets them.

| Subchapter | Use it to | Start here |
|---|---|---|
| Adopt And Index | Give a foreign store a control plane, and read or rebuild the resolved index | [Adopt And Index](adopt-and-index.md) |
| Rechunk | Copy a product into a new layout | [Rechunk A Zarr Product](rechunk/index.md) |
| Upgrade | Convert a Zarr v2 store to Zarr v3 in place | [Upgrade A Zarr v2 Store To v3](upgrade/index.md) |
| Metadata And Snapshots | Change, capture, restore and refresh the metadata | [Metadata And Snapshots](metadata-and-snapshots.md) |
| Other Layout Commands | Add coarse layers, or consolidate the time coordinate | The two rows for `zarr multires` and `zarr consolidate-time-coord` below |
| Inspect And Validate | Compare two stores, and validate a group | [Inspect And Validate](inspect-and-validate.md) |

## The Pages

Each row names one page of the group. The last column states what the command of the page does to the store.

| Task | Command | Effect | Page |
|---|---|---|---|
| Adopt a store that Firecube did not write | `firecube adopt` | Writes the control plane and the label | [Adopt A Foreign Store](adopt-a-foreign-store.md) |
| Show the resolved index | `firecube zarr index show` | Reads only | [Show The Resolved Index](resolved-index/show.md) |
| Verify the resolved index | `firecube zarr index verify` | Reads only | [Verify The Resolved Index](resolved-index/verify.md) |
| Rebuild the resolved index | `firecube zarr index rebuild` | Writes the record | [Rebuild The Resolved Index](resolved-index/rebuild.md) |
| Recover the resolved index | `firecube zarr index rebuild` | Writes the record | [Recover The Resolved Index](resolved-index/recover.md) |
| Learn adoption and a metadata change on a sample store | `firecube adopt`, `firecube zarr metadata set` | Writes the sample store | [Change Metadata Of An Adopted Store](change-metadata-of-an-adopted-store.md) |
| Prepare the source of a rechunk | `firecube adopt`, `firecube snapshot take` | Writes to the source | [Prepare A Source For A Rechunk](rechunk/prepare-a-source.md) |
| Choose the layout of a rechunk | `firecube zarr rechunk` | Writes a new product | [Choose The Layout Of A Rechunk](rechunk/choose-a-layout.md) |
| Preview and run a rechunk | `firecube zarr rechunk` | Writes a new product | [Plan And Run A Rechunk](rechunk/plan-and-run.md) |
| Verify a rechunked product | `firecube zarr compare` | Reads only | [Verify A Rechunked Product](rechunk/verify.md) |
| Finish a rechunk that stopped | `firecube zarr rechunk` | Writes a new product | [Resume A Rechunk](rechunk/resume.md) |
| Write a Zarr v2 copy of a product | `firecube zarr rechunk --zarr-format 2` | Writes a new product | [Export A Zarr v2 Store](export-zarr-v2.md) |
| Run the upgrade | `firecube zarr upgrade` | Writes the store | [Run The Upgrade](upgrade/run.md) |
| Finish an upgrade that stopped | `firecube zarr upgrade` | Writes the store | [Resume An Interrupted Upgrade](upgrade/resume.md) |
| Change an attribute | `firecube zarr metadata set` | Writes the metadata | [Change Zarr Metadata](change-metadata.md) |
| Apply a metadata revision from a plugin | `firecube zarr metadata apply` | Writes the metadata | [Apply A Zarr Metadata Revision](apply-a-metadata-revision.md) |
| Refresh the consolidated metadata | `firecube zarr metadata consolidate` | Writes the metadata | [Refresh The Consolidated Metadata Of A Zarr Product](consolidate-metadata.md) |
| Learn what a snapshot holds | `firecube snapshot` | Reads only | [Snapshots](../snapshots/index.md) |
| Take a snapshot | `firecube snapshot take` | Writes the snapshot | [Take A Snapshot](../snapshots/take.md) |
| List or show snapshots | `firecube snapshot list`, `firecube snapshot show` | Reads only | [List And Show Snapshots](../snapshots/list-and-show.md) |
| Compare two snapshots | `firecube snapshot diff` | Reads only | [Compare Two Snapshots](../snapshots/compare.md) |
| Restore a snapshot | `firecube snapshot restore` | Writes the metadata | [Restore A Snapshot](../snapshots/restore.md) |
| Build multiresolution layers | `firecube zarr multires` | Writes the layers | [Build Multiresolution Layers](multires.md) |
| Consolidate the time coordinate | `firecube zarr consolidate-time-coord` | Rewrites the coordinate | [Consolidate The Time Coordinate Of A Zarr Product](consolidate-time-coord.md) |
| Compare two stores | `firecube zarr compare` | Reads only | [Compare Zarr Stores](compare.md) |
| Compare two stores bit for bit | `firecube zarr compare --strict` | Reads only | [Compare Two Zarr Stores Bit For Bit](compare-strict.md) |
| Validate one group | `firecube zarr validate` | Reads only | [Validate A Zarr Group](validate.md) |

`firecube zarr metadata revisions` lists the installed metadata revisions. It reads only and needs no product.

## Rules That Every Command Shares

- Read [Product Label](../../concepts/product-label.md) to learn which commands need a label and how a store records it.
- Read [Exclusive Maintenance](../../concepts/maintenance-runs.md) to learn which commands take the claim and why you stop every writer first.
- Follow [Recover Runs And Claims](../chunk-manager/recover.md) after a kill.

## Record The State Of A Product

Take a snapshot before and after a change. A release names one state and detects later drift. See [Releases](../releases/index.md).

## Next Steps

- **Task:** [Adopt A Foreign Store](adopt-a-foreign-store.md) is the start for a store that Firecube did not write.
- **Task:** [Rechunk A Zarr Product](rechunk/index.md) changes the layout of a product.
- **Reference:** [Python API](../../reference/python-api.md) documents the same operations for a script.
