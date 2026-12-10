# Python API: Zarr Metadata And Index

This page holds the metadata and index families of `Product.zarr`.

## Metadata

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

## Index

The family `Product.zarr.index` works on the resolved-index record. Its record type, `ResolvedIndexRecord`, is on the [Parallelism](../index-specification.md#firecube.plugin_sdk.ResolvedIndexRecord) page.

::: firecube.ProductZarrIndex
    options:
      filters: ["!^_"]

::: firecube.IndexRebuildResult

::: firecube.IndexVerification
