# Python API

This page is the reference of the top-level `firecube` package, the Python door to a product for its whole life. It covers ingest, maintenance and reading records. Use it in scripts, pipelines and tools. A plugin does not need it, because a plugin imports from `firecube.plugin_sdk`.

Open a product with `firecube.open_product`, used as a context manager. It yields a `firecube.Product`. Act through the methods of that object.

Most `firecube` commands have a method on `Product`. The restore of an archive is the function `firecube.restore_archive`. `Product.records` reads the listings of releases, snapshots, runs, claims and applied metadata revisions. The commands `archive info`, `archive list`, `archive validate`, `plugins` and `completion` have no counterpart in the top-level `firecube` API. The command `zarr compare` has none either, but `firecube.plugin_sdk` offers `compare_zarr_stores`, described in [Core utilities](core-utilities.md).

The module `firecube` does not re-export exceptions. Import the Firecube-specific errors that a call raises from `firecube.errors`. A call also raises the built-in exceptions that its documentation names, for example `ValueError`. Those stay the built-ins, and `firecube.errors` does not export them. See [Errors](errors.md).

## Opening a Product

::: firecube.open_product

::: firecube.StorageUri

::: firecube.StorageDriverConfig

::: firecube.__version__

## Listing Products

The function `firecube.list_products` and its result type `ProductLocation` follow.

::: firecube.list_products

::: firecube.ProductLocation

## Product

`Product` has one method family for each command group: `advise`, `archive`, `catalog`, `chunks`, `parquet`, `release`, `snapshot` and `zarr`. It also has `adopt`, `ingest`, `records`, `identity` and `label`. The sections below follow this order.

::: firecube.Product
    options:
      members:
        - identity
        - label
        - records
        - archive
        - release
        - snapshot
        - zarr
        - chunks
        - advise
        - catalog
        - parquet
        - ingest
        - adopt

The property `Product.identity` returns a `ProductIdentity`.

::: firecube.ProductIdentity

## Archive

`Product.archive` holds the commands that write an archive. Restore is the top-level function `firecube.restore_archive`.

::: firecube.ProductArchive
    options:
      filters: ["!^_"]

::: firecube.restore_archive

::: firecube.ArchiveCreatePlan

::: firecube.ArchiveCreateResult

::: firecube.ArchiveRestorePlan

::: firecube.ArchiveRestoreResult

::: firecube.ArchiveRestoreSource

::: firecube.ChainBackup

## Release

The family `Product.release` holds the release commands.

::: firecube.ProductRelease
    options:
      filters: ["!^_"]

::: firecube.ReleasePlan

::: firecube.ReleaseCreateResult

::: firecube.ReleaseCheck

::: firecube.ObjectVerification

::: firecube.ReleaseDiff

::: firecube.ExtentChange

::: firecube.ObjectDiff

::: firecube.ReleaseExportResult

The record of one release, `ReleaseRecord`, is on the [Zarr Metadata Revision](zarr-metadata-revision.md#firecube.plugin_sdk.ReleaseRecord) page.

## Snapshot

The family `Product.snapshot` holds the metadata snapshot commands.

::: firecube.ProductSnapshot
    options:
      filters: ["!^_"]

::: firecube.Snapshot

::: firecube.SnapshotPlan

::: firecube.SnapshotPreview

::: firecube.SnapshotRecord

::: firecube.SnapshotConsistency

::: firecube.SnapshotRestoreResult

::: firecube.SnapshotDiff

::: firecube.NodeDiff

## Zarr

`Product.zarr` holds the Zarr maintenance commands. Its properties `metadata` and `index` return the two sub-families that follow.

::: firecube.ProductZarr
    options:
      filters: ["!^_"]

::: firecube.UpgradeResult

::: firecube.ZarrValidation

### Rechunk and Layout

::: firecube.RechunkPlan

::: firecube.RechunkResult

::: firecube.LayoutProfile

::: firecube.LayoutRule

::: firecube.ArrayLayout

::: firecube.DtypeCodecs

::: firecube.KeyEncoding

::: firecube.Hours

The types `LayoutDifference` and `StoredLayout` are on the [Core Utilities](core-utilities.md#firecube.plugin_sdk.LayoutDifference) page.

### Preallocate and Slots

::: firecube.PreallocateDryRunGroup

::: firecube.GroupSlotPlan

### Multires and Time Coordinates

The method `Product.zarr.multires` returns a `MultiresResult` for a build and a `MultiresPlan` for a dry run.

::: firecube.MultiresResult

::: firecube.MultiresPlan

::: firecube.ConsolidationSummary

### Metadata

The family `Product.zarr.metadata` works on the metadata documents of the store.

::: firecube.ProductZarrMetadata
    options:
      filters: ["!^_"]

::: firecube.load_zarr_metadata_revisions

::: firecube.ZarrMetadataRevisionResult

::: firecube.ZarrMetadataRevisionRun

::: firecube.InstalledZarrMetadataRevision

::: firecube.AttributeVerdict

::: firecube.MetadataConsolidationResult

### Index

The family `Product.zarr.index` works on the resolved-index record. Its record type, `ResolvedIndexRecord`, is on the [Parallelism](index-specification.md#firecube.plugin_sdk.ResolvedIndexRecord) page.

::: firecube.ProductZarrIndex
    options:
      filters: ["!^_"]

::: firecube.IndexRebuildResult

::: firecube.IndexVerification

## Chunks

The family `Product.chunks` holds the chunk record commands. Its properties `runs`, `claims` and `compact` return the sub-families that follow.

::: firecube.ProductChunks
    options:
      filters: ["!^_"]

::: firecube.ChunkDeletionPlan

::: firecube.ChunkDeletionResult

::: firecube.SpanDeletionPlan

::: firecube.SpanDeletionResult

### Chunk Runs

The family `Product.chunks.runs` holds the run record commands.

::: firecube.ProductChunkRuns
    options:
      filters: ["!^_"]

::: firecube.RunAbandonResult

::: firecube.StaleRunSweep

### Chunk Claims

The family `Product.chunks.claims` holds the write claim commands.

::: firecube.ProductChunkClaims
    options:
      filters: ["!^_"]

::: firecube.ClaimClearResult

::: firecube.StaleClaimSweep

### Chunk Checkpoint

The family `Product.chunks.compact` holds the checkpoint commands.

::: firecube.ProductChunkCompact
    options:
      filters: ["!^_"]

::: firecube.CheckpointResult

::: firecube.CheckpointStatus

## Advise

The family `Product.advise` holds the advice commands.

::: firecube.ProductAdvise
    options:
      filters: ["!^_"]

::: firecube.BatchSizeAdvice

::: firecube.ComplianceReport

::: firecube.ComplianceFinding

## Catalog

The family `Product.catalog` holds the catalog commands.

::: firecube.ProductCatalog
    options:
      filters: ["!^_"]

## Parquet

The family `Product.parquet` holds the Parquet commands.

::: firecube.ProductParquet
    options:
      filters: ["!^_"]

::: firecube.ParquetValidation

::: firecube.ParquetFileIssue

::: firecube.ParquetConsolidation

## Adopt

See [`Product.adopt`](#firecube.Product.adopt).

::: firecube.AdoptionResult

## Ingest

See [`Product.ingest`](#firecube.Product.ingest).

Each definition type and the function `discover` has one entry, on the page that serves plugin authors:

- [`TimeAxis`](index-specification.md#firecube.plugin_sdk.TimeAxis), [`AxisSpec`](index-specification.md#firecube.plugin_sdk.AxisSpec) and [`IndexSpec`](index-specification.md#firecube.plugin_sdk.IndexSpec).
- [`IntegerAxis`](index-specification.md#firecube.plugin_sdk.IntegerAxis), [`IrregularTimeAxis`](index-specification.md#firecube.plugin_sdk.IrregularTimeAxis) and [`RegularTimeAxis`](index-specification.md#firecube.plugin_sdk.RegularTimeAxis).
- [`ZarrGroupSpec`](templates.md#firecube.plugin_sdk.ZarrGroupSpec) and [`ZarrArraySpec`](templates.md#firecube.plugin_sdk.ZarrArraySpec).
- [`discover`](core-utilities.md#firecube.plugin_sdk.discover), [`DiscoveryRequest`](core-utilities.md#firecube.plugin_sdk.DiscoveryRequest) and [`SourceItem`](core-utilities.md#firecube.plugin_sdk.SourceItem).
- [`IngestResult`](context.md#firecube.plugin_sdk.IngestResult), the result type of `ingest`.

## Records

`Product.records` returns the read view of the control-plane records of a product.

::: firecube.ProductRecords
    options:
      filters: ["!^_"]

::: firecube.RunInfo

::: firecube.SpanInfo

::: firecube.ClaimInfo

::: firecube.RunProducer

::: firecube.UnfinishedRuns

::: firecube.RevisionRun

## Constants

The constants of the layout types and of the sealing markers follow.

::: firecube.FULL_EXTENT

::: firecube.STORED

::: firecube.ATTR_PREALLOCATED

::: firecube.ATTR_COORD_MANAGED

## See Also

- [Plugin SDK](plugin-sdk.md)
- [Core Utilities](core-utilities.md)
- [CLI Reference](cli.md)
- [Errors](errors.md)
- [`ManifestError`](exceptions.md#firecube.plugin_sdk.ManifestError)
- [Storage Drivers](storage-drivers.md)
