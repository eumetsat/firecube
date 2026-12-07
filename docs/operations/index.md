# Operations

Operators read these pages to run a task against a Firecube product. For the reasons behind a command, go to [Concepts](../concepts/index.md). For options and file formats, go to [Reference](../reference/cli.md).

Most commands take the product URI with `--target`. Use `file:///data/products/MY_PRODUCT.zarr` for a local product. Use `s3://bucket/products/MY_PRODUCT.zarr` for an S3 product.

## Before You Run A Maintenance Command

Read this page once before you run a command that changes a finished product.

**Pages:** [Before You Run A Maintenance Command](maintenance/index.md)

## Ingest Data

Ingest tasks bring source data into a product from Python or from a STAC catalog.

**Pages:** [Ingest From Python](ingest-from-python.md) · [Ingest From A STAC Catalog](ingest-from-a-stac-catalog.md)

## Storage And Catalogs

Storage tasks reach a product in S3 and publish it through an Intake catalog.

**Pages:** [Configure S3 Access](s3-access.md) · [Access A Public Bucket Anonymously](access-a-public-bucket-anonymously.md) · [Create An Intake Catalog](intake-catalog.md)

## Run In Production

Production tasks run an ingest job unattended, speed it up and observe it.

**Pages:** [Preview An Ingest Run](preview-an-ingest-run.md) · [Control Workspace Cleanup](control-workspace-cleanup.md) · [Measure A Slow Run](tune-performance/measure-a-slow-run.md) · [Speed Up Preprocessing](tune-performance/speed-up-preprocessing.md) · [Speed Up Zarr Writes](tune-performance/speed-up-zarr-writes.md) · [Speed Up Staged Upload](tune-performance/speed-up-staged-upload.md) · [Reduce Memory Use](tune-performance/reduce-memory-use.md) · [Push Metrics To A Gateway](push-metrics-to-a-gateway.md) · [Export Traces Over OTLP](export-traces-over-otlp.md) · [Choose A Log Format](choose-a-log-format.md) · [Carry A Run Identifier](carry-a-run-identifier.md)

## Parallel Zarr Writes

Several workers write one Zarr product when each worker owns a planned range of slots.

**Pages:** [Parallel Zarr Writes](parallel-writes/index.md) · [Preallocate A Product](parallel-writes/preallocate.md) · [Plan Slot Ranges](parallel-writes/plan-slot-ranges.md) · [Start And Verify Workers](parallel-writes/start-workers.md) · [Write Static Arrays Once](parallel-writes/write-static-arrays-once.md) · [Derive Slot Ranges From A Scheduler Index](parallel-writes/derive-slot-ranges-from-a-scheduler-index.md) · [Fix A Refused Slot Range](parallel-writes/fix-refused-slot-range.md)

## Adopt A Store

Adoption brings a Zarr store that Firecube did not write under Firecube control.

**Pages:** [Adopt A Foreign Store](zarr/adopt-a-foreign-store.md) · [Show The Resolved Index](zarr/resolved-index/show.md) · [Verify The Resolved Index](zarr/resolved-index/verify.md) · [Rebuild The Resolved Index](zarr/resolved-index/rebuild.md) · [Migrate A Legacy Resolved Index](zarr/resolved-index/migrate-a-legacy-resolved-index.md) · [Recover From Attrs Drift](zarr/resolved-index/recover-from-attrs-drift.md) · [Recover A Missing Record With A Root Hash](zarr/resolved-index/recover-a-missing-record-with-a-root-hash.md) · [Recover A Corrupted Record](zarr/resolved-index/recover-a-corrupted-record.md) · [Rebuild A Record Without A Backup](zarr/resolved-index/rebuild-a-record-without-a-backup.md)

## Zarr Metadata

Metadata tasks change, revise or refresh the metadata of a finished Zarr product.

**Pages:** [Change Zarr Metadata](zarr/change-metadata.md) · [Allow A Refused Metadata Change](zarr/allow-a-refused-metadata-change.md) · [Recover An Interrupted Metadata Change](zarr/recover-an-interrupted-metadata-change.md) · [Apply A Plugin Metadata Revision](zarr/apply-a-metadata-revision.md) · [Refresh The Consolidated Metadata](zarr/consolidate-metadata.md)

## Zarr Layout

Layout tasks rechunk, upgrade, export or add layers to a finished Zarr product.

**Pages:** [Prepare A Source For A Rechunk](zarr/rechunk/prepare-a-source.md) · [Plan And Run A Rechunk](zarr/rechunk/plan-and-run.md) · [Verify A Rechunked Product](zarr/rechunk/verify.md) · [Resume A Rechunk](zarr/rechunk/resume.md) · [Run The Zarr v2 To v3 Upgrade](zarr/upgrade/run.md) · [Resume An Interrupted Upgrade](zarr/upgrade/resume.md) · [Export A Zarr v2 Store](zarr/export-zarr-v2.md) · [Build Multiresolution Layers](zarr/multires.md) · [Consolidate The Time Coordinate](zarr/consolidate-time-coord.md)

## Compare And Validate

Compare and validate tasks read stores and change nothing.

**Pages:** [Compare Zarr Stores](zarr/compare.md) · [Compare Two Zarr Stores Bit For Bit](zarr/compare-strict.md) · [Validate A Zarr Group](zarr/validate.md)

## Inspect A Product

Inspect tasks read the runs, claims, records and checkpoint of a product.

**Pages:** [List Records](chunk-manager/list-records.md) · [List Runs And Claims](chunk-manager/list-runs-and-claims.md) · [Show The Checkpoint](chunk-manager/show-the-checkpoint.md)

## Recover A Product

Recovery tasks free a product that a crash, a kill or a failed batch blocks.

**Pages:** [Recover After A Crash](recover/recover-after-a-crash.md) · [Recover After A Killed Maintenance Command](recover/recover-after-a-killed-maintenance-command.md) · [Abandon A Stuck Run](recover/abandon-a-stuck-run.md) · [Clear A Blocking Claim](recover/clear-a-blocking-claim.md) · [Abandon A Damaged Run](recover/abandon-a-damaged-run.md) · [Resume After A Failed Batch](recover/resume-after-a-failed-batch.md) · [Finish An Interrupted Control-Plane Upgrade](recover/recover-interrupted-upgrade.md) · [Rebuild The Checkpoint](recover/rebuild-the-checkpoint.md) · [Upgrade A Store Of The Old Layout](recover/upgrade-a-store-of-the-old-layout.md)

## Delete Data And Records

Deletion tasks delete tracked records, the data of a span or both.

**Pages:** [Delete Span Records](chunk-manager/delete-data-and-records.md) · [Delete The Data Of A Span](chunk-manager/delete-the-data-of-a-span.md) · [Reingest A Range](chunk-manager/reingest-a-range.md)

## Snapshots

Snapshot tasks record, compare and restore the metadata of a product.

**Pages:** [Take A Snapshot](snapshots/take.md) · [List And Show Snapshots](snapshots/list-and-show.md) · [Compare Two Snapshots](snapshots/compare.md) · [Restore A Snapshot](snapshots/restore.md)

## Releases

Release tasks name one state of a finished product and verify it later.

**Pages:** [Create A Copied Release](releases/create-a-copied-release.md) · [Create A Pinned Release](releases/create-a-pinned-release.md) · [Write The Dataset Version Before A Release](releases/write-the-dataset-version.md) · [Repeat Or Resume A Release](releases/repeat-or-resume-a-release.md) · [Recover A Killed Release](releases/recover-a-killed-release.md) · [List And Show Releases](releases/list-and-show.md) · [Verify A Release](releases/verify-a-release.md) · [Replace A Deleted Version](releases/replace-a-deleted-version.md) · [Compare Releases](releases/compare.md) · [Export A Pinned Release](releases/export.md) · [Read A Pinned Release From Python](releases/read-a-pinned-release.md)

## Archives

Archive tasks pack a product into a zip file and restore it.

**Pages:** [Create A Full Archive](archive/create-a-full-archive.md) · [Create An Incremental Archive](archive/create-an-incremental-archive.md) · [Inspect An Archive](archive/inspect.md) · [Restore An Archive](archive/restore-an-archive.md) · [Restore A Chain Of Archives](archive/restore-a-chain-of-archives.md) · [Overwrite An Existing Archive Or Restore Target](archive/overwrite-an-existing-archive-or-restore-target.md) · [Recover From An Interrupted Restore](archive/recover-from-an-interrupted-restore.md) · [Read An Archive With Xarray](archive/read-a-release-with-xarray.md)

## Tutorials

Tutorials teach a workflow on a scratch product.

**Pages:** [Fix A Chunk Ownership Refusal](parallel-writes/fix-chunk-ownership-refusal.md) · [Run Parallel Zarr Writes](parallel-writes/run.md) · [Change Metadata Of An Adopted Store](zarr/change-metadata-of-an-adopted-store.md) · [Back Up A Product With Incremental Backups](archive/incremental-backups.md)

## What's Next

- **Task:** [Before You Run A Maintenance Command](maintenance/index.md) lists the rules that every maintenance command shares.
- **Concept:** [Concepts](../concepts/index.md) explains how Firecube works.
- **Reference:** [Reference](../reference/cli.md) lists every option.
