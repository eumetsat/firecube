# Core Utilities

This reference covers the helper functions exported from `firecube.plugin_sdk`
for use inside plugin hooks: URI and filesystem handling, source discovery,
dataset preparation, and time conversion.

`RESERVED_ARRAY_ATTRS`, `assert_attrs_safe()`, and
`FIRECUBE_STATIC_WRITTEN_ATTR` describe the array attribute keys Firecube
owns for Zarr writes. The sealing marker constants are operator-tooling
surface. `firecube zarr preallocate` and `firecube zarr consolidate-time-coord`
stamp them. They are documented with those commands in
[CLI reference](cli.md).

`compare_zarr_stores()` performs a read-only, driver-aware comparison of two
Zarr stores and returns `ZarrCompareReport`.

{{ render_api_summary("firecube.plugin_sdk", [
    "parse_uri",
    "is_remote_target",
    "infer_target_protocol",
    "local_path_from_target",
    "create_filesystem_for_uri",
    "path_stats",
    "ensure_directory",
    "delete_path",
    "discover",
    "DiscoveryRequest",
    "SourceItem",
    "discover_input_files",
    "prepare_netcdf_for_zarr",
    "clean_netcdf_encoding",
    "normalize_string_vars",
    "rename_time_dim",
    "read_hdf5_array",
    "materialize_hdf5_path",
    "extract_all_from_zips",
    "epoch_s_to_iso",
    "iso_to_epoch_s",
    "coerce_to_epoch_s",
    "normalize_epoch_iso",
    "RESERVED_ARRAY_ATTRS",
    "assert_attrs_safe",
    "FIRECUBE_STATIC_WRITTEN_ATTR",
    "BatchResourceRegistry",
    "physical_chunk_keys_for_region",
    "chunk_axis_range",
    "axis_selection_is_chunk_aligned",
    "ZarrCompareReport",
    "compare_zarr_stores",
]) }}

## URI And Filesystem

::: firecube.plugin_sdk.parse_uri

::: firecube.plugin_sdk.is_remote_target

::: firecube.plugin_sdk.infer_target_protocol

::: firecube.plugin_sdk.local_path_from_target

::: firecube.plugin_sdk.create_filesystem_for_uri

::: firecube.plugin_sdk.path_stats

::: firecube.plugin_sdk.ensure_directory

::: firecube.plugin_sdk.delete_path

## Source Discovery

::: firecube.plugin_sdk.discover

::: firecube.plugin_sdk.DiscoveryRequest

::: firecube.plugin_sdk.SourceItem

::: firecube.plugin_sdk.discover_input_files

## Dataset Preparation

::: firecube.plugin_sdk.prepare_netcdf_for_zarr

::: firecube.plugin_sdk.clean_netcdf_encoding

::: firecube.plugin_sdk.normalize_string_vars

::: firecube.plugin_sdk.rename_time_dim

::: firecube.plugin_sdk.read_hdf5_array

::: firecube.plugin_sdk.materialize_hdf5_path

## ZIP Extraction

::: firecube.plugin_sdk.extract_all_from_zips

## Time Conversion

::: firecube.plugin_sdk.epoch_s_to_iso

::: firecube.plugin_sdk.iso_to_epoch_s

::: firecube.plugin_sdk.normalize_epoch_iso

`coerce_to_epoch_s()` is documented with the direct-Zarr index types in
[Index Specification](parallelism.md).

## Reserved Array Attributes

::: firecube.plugin_sdk.RESERVED_ARRAY_ATTRS

::: firecube.plugin_sdk.assert_attrs_safe

::: firecube.plugin_sdk.FIRECUBE_STATIC_WRITTEN_ATTR

The sealing markers record who owns a time-coordinate array's values.
`firecube zarr preallocate` stamps `ATTR_PREALLOCATED` on grid-valued
coordinates and `ATTR_COORD_MANAGED` on observed-values coordinates it
materializes; `firecube zarr consolidate-time-coord` stamps
`ATTR_PREALLOCATED` together with `ATTR_CONSOLIDATED_AT`.

`ATTR_PREALLOCATED` and `ATTR_COORD_MANAGED` are documented in
[Python API](python-api.md#firecube.ATTR_PREALLOCATED).
`ATTR_CONSOLIDATED_AT` and `assert_coord_markers_consistent()` are not in
`firecube.plugin_sdk`. Their import path `firecube.core.api` is deprecated until v0.2.0.

::: firecube.core.api.ATTR_CONSOLIDATED_AT

::: firecube.core.api.assert_coord_markers_consistent

## Batch Resources

::: firecube.plugin_sdk.BatchResourceRegistry

## Zarr Chunk Geometry

::: firecube.plugin_sdk.physical_chunk_keys_for_region

::: firecube.plugin_sdk.chunk_axis_range

::: firecube.plugin_sdk.axis_selection_is_chunk_aligned

## Zarr Store Comparison

::: firecube.plugin_sdk.ZarrCompareReport

::: firecube.plugin_sdk.compare_zarr_stores

::: firecube.plugin_sdk.strict_compare_zarr_stores

::: firecube.plugin_sdk.StrictCompareReport

::: firecube.plugin_sdk.StrictDifference

::: firecube.plugin_sdk.StrictDifferenceKind

::: firecube.plugin_sdk.StoredLayout

::: firecube.plugin_sdk.LayoutDifference

## See Also

- [Index Specification](parallelism.md)
- [Storage Drivers](storage-drivers.md)
