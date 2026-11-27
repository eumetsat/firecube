# Product

The top-level module `firecube` is the Python door to a product for its whole life. It covers ingest, maintenance and reading records. Use it in scripts, pipelines and tools. A plugin does not need it, because a plugin imports from `firecube.plugin_sdk`.

Open a product with `firecube.open_product`, used as a context manager. It yields a `firecube.Product`. Act through the methods of that object. The method families mirror the `firecube` command tree.

Exceptions are not re-exported from `firecube`. Most are in `firecube.core.errors`. See [Exceptions](exceptions.md). `Product.session` and `Product.manager` are internal. Do not use them.

## Opening a Product

::: firecube.open_product

::: firecube.StorageUri

::: firecube.StorageDriverConfig

::: firecube.__version__

## Product

`Product` has one method family for each command group: `archive`, `release`, `snapshot` and `zarr`. It also has `adopt`, `ingest` and `records`. The sections below follow this order.

::: firecube.Product
    options:
      inherited_members: true
      members:
        - label
        - archive
        - release
        - snapshot
        - zarr
        - adopt
        - ingest
        - records

## Archive

`Product.archive` holds the commands that write an archive. Restore is the top-level function `firecube.restore_archive`.

::: firecube.ProductArchive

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

::: firecube.ReleasePlan

::: firecube.ReleaseCreateResult

::: firecube.ReleaseCheck

::: firecube.ReleaseVerification

::: firecube.ObjectVerification

::: firecube.ReleaseDiff

::: firecube.ExtentChange

::: firecube.ObjectDiff

::: firecube.ReleaseExportResult

The record of one release, `ReleaseRecord`, is on the [Zarr Metadata Revision](zarr-metadata-revision.md#firecube.plugin_sdk.ReleaseRecord) page.

## Snapshot

The family `Product.snapshot` holds the metadata snapshot commands.

::: firecube.ProductSnapshot

::: firecube.Snapshot

::: firecube.SnapshotPlan

::: firecube.SnapshotPreview

::: firecube.SnapshotRecord

::: firecube.SnapshotConsistency

::: firecube.SnapshotRestoreResult

## Zarr

`Product.zarr` holds the Zarr maintenance commands. Its properties `metadata` and `index` return the two sub-families that follow.

::: firecube.ProductZarr

::: firecube.UpgradeResult

### Rechunk and Layout

::: firecube.RechunkPlan

::: firecube.RechunkResult

::: firecube.LayoutProfile

::: firecube.LayoutRule

::: firecube.ArrayLayout

::: firecube.DtypeCodecs

::: firecube.KeyEncoding

::: firecube.Hours

::: firecube.LayoutDifference

::: firecube.StoredLayout

### Preallocate and Slots

::: firecube.PreallocateHost

::: firecube.PreallocateDryRunGroup

::: firecube.GroupSlotPlan

### Multires and Time Coordinates

::: firecube.ZarrMultiresBuilder

::: firecube.MultiresConfig

::: firecube.ConsolidationSummary

### Metadata

The family `Product.zarr.metadata` works on the metadata documents of the store.

::: firecube.ProductZarrMetadata

::: firecube.load_zarr_metadata_revisions

::: firecube.ZarrMetadataRevisionResult

::: firecube.ZarrMetadataRevisionRun

::: firecube.InstalledZarrMetadataRevision

::: firecube.AttributeVerdict

::: firecube.MetadataConsolidationResult

### Index

The family `Product.zarr.index` works on the resolved-index record.

::: firecube.ProductZarrIndex

::: firecube.IndexRebuildResult

::: firecube.IndexVerification

## Adopt

See [`Product.adopt`](#firecube.Product.adopt).

::: firecube.AdoptionResult

## Ingest

See [`Product.ingest`](#firecube.Product.ingest).

Each definition type and the function `discover` has one entry, on the page that serves plugin authors:

- [`TimeAxis`](parallelism.md#firecube.plugin_sdk.TimeAxis), [`AxisSpec`](parallelism.md#firecube.plugin_sdk.AxisSpec) and [`IndexSpec`](parallelism.md#firecube.plugin_sdk.IndexSpec).
- [`IntegerAxis`](parallelism.md#firecube.plugin_sdk.IntegerAxis), [`IrregularTimeAxis`](parallelism.md#firecube.plugin_sdk.IrregularTimeAxis) and [`RegularTimeAxis`](parallelism.md#firecube.plugin_sdk.RegularTimeAxis).
- [`ZarrGroupSpec`](templates.md#firecube.plugin_sdk.ZarrGroupSpec) and [`ZarrArraySpec`](templates.md#firecube.plugin_sdk.ZarrArraySpec).
- [`discover`](core-utilities.md#firecube.plugin_sdk.discover).

## Records

`Product.records` returns the read view of the control-plane records of a product.

::: firecube.ProductRecords

::: firecube.RunInfo

::: firecube.SpanInfo

::: firecube.ClaimInfo

::: firecube.RunProducer

::: firecube.UnfinishedRuns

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
- [Exceptions](exceptions.md)
- [Storage Drivers](storage-drivers.md)
