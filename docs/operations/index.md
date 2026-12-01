# Operations

Use these pages to run coordinated write workflows and to inspect, recover,
clean up, archive, or restore Firecube products.

Operations commands work against a product URI:

```bash
firecube chunks list --target "file:///data/products/MY_PRODUCT.zarr"
```

For S3 products, use the full S3 URI:

```bash
firecube chunks list --target "s3://bucket/products/MY_PRODUCT.zarr"
```

## Preflight

Storage setup for `--all-products` is in [Delete Records And Data](chunk-manager/delete-data-and-records.md#preflight). For S3 access and the source URI kinds, see [Storage And Data Access](storage-and-data-access.md).

## Common Tasks

### Storage And Data Access

| Task | Start here |
|---|---|
| Choose a page for your source, your storage and your door | [Storage And Data Access](storage-and-data-access.md) |
| Configure an S3-backed ingestion | [Configure S3 Access](s3-access.md) |
| Ingest a product from a Python script | [Ingest A Product From Python](ingest-from-python.md) |
| Ingest from a STAC API | [Ingest From A STAC API](ingest-from-a-stac-api.md) |
| Create an Intake catalog for a product | [Create an Intake Catalog](intake-catalog.md) |

### Run And Tune

| Task | Start here |
|---|---|
| Choose production defaults around the command | [Run In Production](run-in-production.md) |
| Tune the speed and memory of a run | [Tune Performance](tune-performance.md) |
| Connect metrics, logs and traces | [Enable Observability](enable-observability.md) |

### Parallel Zarr Writes

| Task | Start here |
|---|---|
| Find the page for a parallel write | [Parallel Zarr Writes](parallel-writes/index.md) |
| Run several workers against one Zarr group | [Run Parallel Zarr Writes](parallel-writes/run.md) |
| Preallocate a product before the workers start | [Preallocate A Product](parallel-writes/preallocate.md) |
| Divide the slots among the workers | [Plan Slot Ranges](parallel-writes/plan-slot-ranges.md) |
| Start the workers and check their results | [Start And Verify Workers](parallel-writes/start-workers.md) |
| Fix a refused slot range | [Fix A Refused Slot Range](parallel-writes/fix-refused-slot-range.md) |
| Fix a chunk ownership refusal, step by step | [Fix A Chunk Ownership Refusal](parallel-writes/fix-chunk-ownership-refusal.md) |

### Zarr Products

| Task | Start here |
|---|---|
| Find the page for a finished Zarr product | [Zarr Products](zarr/index.md) |
| Choose between adopting a store and reading its resolved index | [Adopt And Index](zarr/adopt-and-index.md) |
| Adopt a store that Firecube did not write | [Adopt A Foreign Store](zarr/adopt-a-foreign-store.md) |
| Show the resolved index of a product | [Show The Resolved Index](zarr/resolved-index/show.md) |
| Verify the resolved index of a product | [Verify The Resolved Index](zarr/resolved-index/verify.md) |
| Write a missing resolved index or migrate a legacy one | [Rebuild The Resolved Index](zarr/resolved-index/rebuild.md) |
| Recover from attrs drift or a corrupt resolved index | [Recover The Resolved Index](zarr/resolved-index/recover.md) |
| Change the metadata of an adopted store, step by step | [Change Metadata Of An Adopted Store](zarr/change-metadata-of-an-adopted-store.md) |
| Rechunk a Zarr product | [Rechunk A Zarr Product](zarr/rechunk/index.md) |
| Prepare a source for a rechunk | [Prepare A Source For A Rechunk](zarr/rechunk/prepare-a-source.md) |
| Choose the layout of a rechunk | [Choose The Layout Of A Rechunk](zarr/rechunk/choose-a-layout.md) |
| Preview and run a rechunk | [Plan And Run A Rechunk](zarr/rechunk/plan-and-run.md) |
| Verify a rechunked product | [Verify A Rechunked Product](zarr/rechunk/verify.md) |
| Finish a rechunk that stopped | [Resume A Rechunk](zarr/rechunk/resume.md) |
| Export a Zarr v2 store | [Export A Zarr v2 Store](zarr/export-zarr-v2.md) |
| Upgrade a Zarr v2 store to v3 | [Upgrade A Zarr v2 Store To v3](zarr/upgrade/index.md) |
| Run the upgrade of a Zarr v2 store | [Run The Upgrade](zarr/upgrade/run.md) |
| Finish an upgrade that stopped | [Resume An Interrupted Upgrade](zarr/upgrade/resume.md) |
| Choose between a metadata change, a snapshot and a refresh | [Metadata And Snapshots](zarr/metadata-and-snapshots.md) |
| Change the Zarr metadata of a product | [Change Zarr Metadata](zarr/change-metadata.md) |
| Apply a Zarr metadata revision that a plugin installs | [Apply A Zarr Metadata Revision](zarr/apply-a-metadata-revision.md) |
| Refresh the consolidated metadata of a Zarr product | [Refresh The Consolidated Metadata Of A Zarr Product](zarr/consolidate-metadata.md) |
| Learn what a snapshot holds | [Snapshots](zarr/snapshots/index.md) |
| Take a snapshot of a product | [Take A Snapshot](zarr/snapshots/take.md) |
| List or show snapshots | [List And Show Snapshots](zarr/snapshots/list-and-show.md) |
| Compare two snapshots | [Compare Two Snapshots](zarr/snapshots/compare.md) |
| Put the metadata of a snapshot back | [Restore A Snapshot](zarr/snapshots/restore.md) |
| Build multiresolution layers | [Build Multiresolution Layers](zarr/multires.md) |
| Consolidate the time coordinate of a product | [Consolidate The Time Coordinate Of A Zarr Product](zarr/consolidate-time-coord.md) |
| Choose between a comparison and a validation | [Inspect And Validate](zarr/inspect-and-validate.md) |
| Compare two Zarr stores | [Compare Zarr Stores](zarr/compare.md) |
| Prove that two Zarr stores hold the same bits | [Compare Two Zarr Stores Bit For Bit](zarr/compare-strict.md) |
| Validate a Zarr group | [Validate A Zarr Group](zarr/validate.md) |

### ChunkManager

| Task | Start here |
|---|---|
| Find the page for the `.firecube/` control plane | [ChunkManager Operations](chunk-manager/index.md) |
| Inspect product state | [Inspect ChunkManager State](chunk-manager/inspect.md) |
| Recover from a crashed run | [Recover Runs And Claims](chunk-manager/recover.md) |
| Resume ingestion after a failed batch | [Resume After A Failed Batch](chunk-manager/recover-failed-batch.md) |
| Finish an interrupted upgrade | [Finish An Interrupted Upgrade](chunk-manager/recover-interrupted-upgrade.md) |
| Recover after a crash | [Post-Crash Recovery](chunk-manager/post-crash-recovery.md) |
| Abandon a damaged run | [Abandon A Damaged Run](chunk-manager/abandon-damaged-run.md) |
| Delete records and data | [Delete Records And Data](chunk-manager/delete-data-and-records.md) |
| Delete stale spans or reingest a range | [Delete Spans And Reingest A Range](chunk-manager/delete.md) |
| Check or rebuild the checkpoint | [Checkpoint](chunk-manager/compact.md) |

### Archive

| Task | Start here |
|---|---|
| Find the page for an archive task | [Archive Operations](archive/index.md) |
| Create a portable `.zip` archive | [Create Archives](archive/create.md) |
| Inspect or validate an archive | [Inspect And Validate Archives](archive/inspect.md) |
| Restore an archive to Zarr | [Restore Archives](archive/restore.md) |
| Archive and restore from a script | [Archive And Restore From Python](archive/archive-from-python.md) |
| Back up a product with incremental backups | [Back Up A Product With Incremental Backups](archive/incremental-backups.md) |
| Open the data of a release from its archive | [Read A Release With Xarray](archive/read-a-release-with-xarray.md) |
| Create, inspect or restore a `.tgm` archive | [Work With Tensogram Archives](archive/tensogram.md) |

### Maintenance

| Task | Start here |
|---|---|
| Find the prerequisites and the rules that every maintenance command shares | [Maintenance Operations](maintenance/index.md) |

### Releases

| Task | Start here |
|---|---|
| Name a state of a product, keep its bytes or check it later | [Releases](releases/index.md) |
| Create a release | [Create A Release](releases/create.md) |
| List or show releases | [List And Show Releases](releases/list-and-show.md) |
| Verify a release | [Verify A Release](releases/verify.md) |
| Compare two releases | [Compare Releases](releases/compare.md) |
| Export a pinned release | [Export A Pinned Release](releases/export.md) |
| Read a pinned release from Python | [Read A Pinned Release From Python](releases/read-a-pinned-release.md) |

## Safety Rules

- Run dry-run commands first when available.
- Use `--yes-i-really-mean-it` only after the dry-run output matches what you
  intend to change.
- Use `--force` only for the specific commands where it is documented. It is an
  operational bypass, not a confirmation flag.
- Keep `.firecube/` with the product unless you are intentionally discarding
  Firecube run history and cleanup state.

## Next Steps

- **[Storage And Data Access](storage-and-data-access.md)**: choose a page for your source, your storage and your door.
- **[Run In Production](run-in-production.md)**: choose production defaults around the command.
- **[Parallel Zarr Writes](parallel-writes/index.md)**: preallocate, plan, and run slot workers.
- **[Zarr Products](zarr/index.md)**: change, check or move a finished Zarr product.
- **[ChunkManager Operations](chunk-manager/index.md)**: operate the product-local `.firecube/` control plane.
- **[Archive Operations](archive/index.md)**: create, inspect, validate, or restore `.zip` archives and existing `.tgm` archives.
- **[Maintenance Operations](maintenance/index.md)**: the prerequisites and the rules that every maintenance command shares. Snapshot Metadata is under Zarr Products.
- **[Releases](releases/index.md)**: create, list, verify, compare and export the releases of a product.
- **[ChunkManager Records](../concepts/control-plane.md)**: understand the model before running commands.
