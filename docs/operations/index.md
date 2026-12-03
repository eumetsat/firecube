# Operations

Operators read these pages to run a task against a Firecube product. Each page names the command and the steps to run it. [Concepts](../concepts/index.md) explain how Firecube works. [Reference](../reference/cli.md) lists options and file formats.

## Product Target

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

## Storage And Data Access

Use this group when you must get data into a product or reach a product in storage.

- [Storage And Data Access](storage-and-data-access.md): choose the page for your source, your storage and your door, the command line or Python.
- [Configure S3 Access](s3-access.md): configure credentials and run an installed plugin against an S3 or S3-compatible product target.
- [Ingest A Product From Python](ingest-from-python.md): run a plugin into a product from a Python script and read the run record.
- [Ingest From A STAC API](ingest-from-a-stac-api.md): ingest the granules of one STAC API collection instead of a local directory.
- [Create An Intake Catalog](intake-catalog.md): generate an Intake catalog for an existing Zarr or Parquet product and check that Intake resolves it.

## Production Runs

Use this group when an ingest job runs unattended, runs slowly or needs metrics, logs and traces.

- [Run In Production](run-in-production.md): set up an unattended ingest job from CI, cron, a container or an orchestrator.
- [Tune Performance](tune-performance.md): find the phase that dominates a slow or memory-hungry run and change the matching setting.
- [Enable Observability](enable-observability.md): push metrics, export traces over OTLP, choose a log format and carry one run identifier.

## Parallel Zarr Writes

Use this group when several workers write one Zarr product.

- [Parallel Zarr Writes](parallel-writes/index.md): find the page for your task when several workers write one Zarr product.
- [Run Parallel Zarr Writes](parallel-writes/run.md): preallocate, plan, start the workers and verify the runs of one parallel write.
- [Preallocate A Product](parallel-writes/preallocate.md): create or validate the shared schema of a Zarr product before the workers start.
- [Plan Slot Ranges](parallel-writes/plan-slot-ranges.md): plan the slot ranges of the workers, choose a slot size and find the owner of each group.
- [Start And Verify Workers](parallel-writes/start-workers.md): start one worker for each planned range and verify the runs.
- [Fix A Refused Slot Range](parallel-writes/fix-refused-slot-range.md): find the refusal message of a slot range, apply the action and run the range again.
- [Fix A Chunk Ownership Refusal](parallel-writes/fix-chunk-ownership-refusal.md): cause a chunk ownership refusal on a local store, then fix it with ranges that fit.

## Zarr Products

Use this group when you change, check or move a finished Zarr product.

- [Zarr Products](zarr/index.md): find the page for work on a Zarr product that is already written.

### Adopt And Index

- [Adopt And Index](zarr/adopt-and-index.md): choose between adopting a foreign store and reading, verifying or rebuilding its resolved index.
- [Adopt A Foreign Store](zarr/adopt-a-foreign-store.md): adopt a Zarr store that Firecube did not write and run the maintenance commands on it.
- [Show The Resolved Index](zarr/resolved-index/show.md): print the resolved-index record of a Zarr product, read it as JSON and list time-axis timestamps.
- [Verify The Resolved Index](zarr/resolved-index/verify.md): verify that the resolved-index record of a Zarr product is sound and read each verdict.
- [Rebuild The Resolved Index](zarr/resolved-index/rebuild.md): write a missing resolved-index record from a plugin, preview the write or migrate a legacy record.
- [Recover The Resolved Index](zarr/resolved-index/recover.md): recover the resolved-index record of a Zarr format 3 product after attrs drift or corruption.
- [Change Metadata Of An Adopted Store](zarr/change-metadata-of-an-adopted-store.md): create a store with xarray, adopt it, add a title and compare the snapshots.

### Rechunk

- [Rechunk A Zarr Product](zarr/rechunk/index.md): copy a finished Zarr product into a new layout and prove that the copy equals the source.
- [Prepare A Source For A Rechunk](zarr/rechunk/prepare-a-source.md): make a finished Zarr product ready as the source of a rechunk: label, pin and no writers.
- [Choose The Layout Of A Rechunk](zarr/rechunk/choose-a-layout.md): state the chunks, shards, codecs and chunk key encoding of the rechunk output.
- [Plan And Run A Rechunk](zarr/rechunk/plan-and-run.md): preview and run a rechunk, then read the result as text or as JSON.
- [Verify A Rechunked Product](zarr/rechunk/verify.md): show that the rechunk output holds the values of the source and use the copy as a source.
- [Resume A Rechunk](zarr/rechunk/resume.md): finish a rechunk that stopped before it ended by running the same command again.
- [Export A Zarr v2 Store](zarr/export-zarr-v2.md): write a Zarr v2 copy of a Zarr v3 product for readers of v2 and verify its values.

### Upgrade

- [Upgrade A Zarr v2 Store To v3](zarr/upgrade/index.md): convert a Zarr v2 store to a Zarr v3 product in place. The command writes metadata only.
- [Run The Upgrade](zarr/upgrade/run.md): convert a small Zarr v2 store to Zarr v3 in place and check the result.
- [Resume An Interrupted Upgrade](zarr/upgrade/resume.md): finish a Zarr upgrade that stopped before it ended, or find the refusal that blocks it.

### Metadata And Snapshots

- [Metadata And Snapshots](zarr/metadata-and-snapshots.md): choose between a metadata change, a snapshot and a refresh of the consolidated metadata.
- [Change Zarr Metadata](zarr/change-metadata.md): change attributes in the metadata documents of a finished Zarr product with `zarr metadata set`.
- [Apply A Zarr Metadata Revision](zarr/apply-a-metadata-revision.md): apply the Zarr metadata revision of a plugin to a finished product and recover from an interrupt.
- [Refresh The Consolidated Metadata Of A Zarr Product](zarr/consolidate-metadata.md): refresh the consolidated metadata image when readers see an old array shape after an ingest.

### Other Layout Commands

- [Build Multiresolution Layers](zarr/multires.md): add coarser copies of a Zarr v3 latitude and longitude product for viewers.
- [Consolidate The Time Coordinate Of A Zarr Product](zarr/consolidate-time-coord.md): rewrite the time coordinate of a local product into dense chunks and check the result.

### Inspect And Validate

- [Inspect And Validate](zarr/inspect-and-validate.md): choose between comparing two Zarr stores and validating one group. Every command reads only.
- [Compare Zarr Stores](zarr/compare.md): show that two Zarr stores hold equivalent data and read the result of the comparison.
- [Compare Two Zarr Stores Bit For Bit](zarr/compare-strict.md): prove that a copy holds the bits of its source and size the memory.
- [Validate A Zarr Group](zarr/validate.md): validate one group of a Zarr product, bound the cost and read the JSON report.

## ChunkManager

Use this group when you inspect run history, free a blocked product or clean up the `.firecube/` control plane.

- [ChunkManager Operations](chunk-manager/index.md): find the page for inspecting, recovering or cleaning up the `.firecube/` control plane of a product.
- [Inspect ChunkManager State](chunk-manager/inspect.md): inspect product state before a recovery or a cleanup. The commands change nothing.
- [Recover Runs And Claims](chunk-manager/recover.md): free a product after a kill stopped a command or a writer left a blocking claim.
- [Resume After A Failed Batch](chunk-manager/recover-failed-batch.md): run ingestion again after a run recorded failed, keep the finished batches and check the result.
- [Finish An Interrupted Upgrade](chunk-manager/recover-interrupted-upgrade.md): recover a store by hand when a command refuses with the message that names an interrupted upgrade.
- [Post-Crash Recovery](chunk-manager/post-crash-recovery.md): clear stale runs and write claims in one pass after a cluster crash, an eviction or a SIGKILL.
- [Abandon A Damaged Run](chunk-manager/abandon-damaged-run.md): abandon a run with the status damaged, which blocks writers as a started run does.
- [Delete Records And Data](chunk-manager/delete-data-and-records.md): delete the tracked records of a product and the storage objects that they name.
- [Delete Spans And Reingest A Range](chunk-manager/delete.md): delete the data that a span wrote and write the range again.
- [Checkpoint](chunk-manager/compact.md): check the checkpoint of one product and write it again.

## Snapshots, Releases And Archives

Use this group when you keep a finished product in a known state: a snapshot, a release or an archive.

### Snapshots

- [Snapshots](snapshots/index.md): find the command that records, compares or restores the metadata of a Zarr product.
- [Take A Snapshot](snapshots/take.md): capture the metadata documents of a product, pin a source with an inventory and read the consistency.
- [List And Show Snapshots](snapshots/list-and-show.md): find the snapshots of a product and read one record.
- [Compare Two Snapshots](snapshots/compare.md): see which metadata documents and node attributes differ between two snapshots.
- [Restore A Snapshot](snapshots/restore.md): preview a restore, put the metadata documents of a snapshot back and recover from an interrupt.

### Releases

- [Releases](releases/index.md): name one state of a finished product, keep its bytes and verify later that the state holds.
- [Create A Release](releases/create.md): build a copied or a pinned release of a finished product and verify it.
- [List And Show Releases](releases/list-and-show.md): find the releases of a product and read one record.
- [Verify A Release](releases/verify.md): check that the artifact or the version pins of a release still equal its inventory.
- [Compare Releases](releases/compare.md): see what differs between a release and the live cube, or between two releases.
- [Export A Pinned Release](releases/export.md): copy the objects of a pinned release to a new artifact before a bucket rule destroys them.
- [Read A Pinned Release From Python](releases/read-a-pinned-release.md): read the bytes of a pinned release from Python without a copy.
- [Read A Release With Xarray](releases/read-a-release-with-xarray.md): open the data of a copied release, a full backup or an incremental backup with xarray.

### Archives

- [Archive Operations](archive/index.md): find the page for turning a finished Zarr product into a portable zip file and back.
- [Create Archives](archive/create.md): write a full or incremental zip archive of a Zarr product, preview it and recover from a failure.
- [Inspect And Validate Archives](archive/inspect.md): read the metadata of an archive, list its contents and validate it before a transfer.
- [Restore Archives](archive/restore.md): restore a zip or tgm archive to a Zarr store, preview it and recover from an interrupt.
- [Archive And Restore From Python](archive/archive-from-python.md): archive a Firecube product from a script and restore the archive.
- [Back Up A Product With Incremental Backups](archive/incremental-backups.md): write a chain of zip archives, check each link and restore the newest state.
- [Work With Tensogram Archives](archive/tensogram.md): create, inspect or restore a Tensogram archive.

## Maintenance

Use this page before you run a command that changes a finished product.

- [Maintenance Operations](maintenance/index.md): read the prerequisites and the rules that every command shares when it changes a finished product.

## Safety Rules

- Run dry-run commands first when available.
- Use `--yes-i-really-mean-it` only after the dry-run output matches what you
  intend to change.
- Use `--force` only for the specific commands where it is documented. It is an
  operational bypass, not a confirmation flag.
- Keep `.firecube/` with the product unless you are intentionally discarding
  Firecube run history and cleanup state.

## Placing A New Page

A task goes to the group that names what the reader runs. If no group names it, add the group to the Operations nav and to this index.
