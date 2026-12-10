# Python API: Zarr

`Product.zarr` holds the Zarr maintenance commands. Its properties `metadata` and `index` return the two sub-families on the [Zarr Metadata And Index](zarr-metadata-and-index.md) page.

::: firecube.ProductZarr
    options:
      filters: ["!^_"]

::: firecube.UpgradeResult

::: firecube.ZarrValidation

## Rechunk and Layout

::: firecube.RechunkPlan

::: firecube.RechunkResult

::: firecube.LayoutProfile

::: firecube.LayoutRule

::: firecube.ArrayLayout

::: firecube.DtypeCodecs

::: firecube.KeyEncoding

::: firecube.Hours

The types `LayoutDifference` and `StoredLayout` are on the [Core Utilities](../core-utilities.md#firecube.plugin_sdk.LayoutDifference) page.

## Preallocate and Slots

::: firecube.PreallocateDryRunGroup

::: firecube.GroupSlotPlan

## Multires and Time Coordinates

The method `Product.zarr.multires` returns a `MultiresResult` for a build and a `MultiresPlan` for a dry run.

::: firecube.MultiresResult

::: firecube.MultiresPlan

::: firecube.ConsolidationSummary
