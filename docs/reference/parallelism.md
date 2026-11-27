# Index Specification

This reference covers the public types used to declare and resolve direct-Zarr index specs. `TimeAxis` provides the recommended intent-named constructors for time axes. `IndexSpec`, `RegularTimeAxis`, `IntegerAxis`, and `IrregularTimeAxis` describe the layout. `AUTO` is the sentinel that tells the engine to discover coordinates at planning time. `inspect_item()` returns `ItemInfo`, and `resolve_index_spec()` turns the declarative spec into a cached `ResolvedIndex` for the run.

`coerce_to_epoch_s()` normalizes supported timestamp values to Unix epoch seconds.

`ResolvedIndexRecord` is the on-disk control-plane record written after the engine resolves an `IndexSpec`.

{{ render_api_summary("firecube.plugin_sdk", [
    "TimeAxis",
    "AxisSpec",
    "IndexSpec",
    "IntegerAxis",
    "IrregularTimeAxis",
    "AUTO",
    "RegularTimeAxis",
    "ItemInfo",
    "ResolvedIndex",
    "ResolvedIndexRecord",
    "coerce_to_epoch_s",
    "resolve_index_spec",
]) }}

## Index Types

Import these from `firecube.plugin_sdk`.

::: firecube.plugin_sdk.TimeAxis

::: firecube.plugin_sdk.AxisSpec

::: firecube.plugin_sdk.IndexSpec

::: firecube.plugin_sdk.IntegerAxis

::: firecube.plugin_sdk.IrregularTimeAxis

::: firecube.plugin_sdk.AUTO

::: firecube.plugin_sdk.RegularTimeAxis

::: firecube.plugin_sdk.ItemInfo

::: firecube.plugin_sdk.ResolvedIndex

::: firecube.plugin_sdk.ResolvedIndexRecord

::: firecube.plugin_sdk.resolve_index_spec

## Time Conversion

Import `coerce_to_epoch_s()` from `firecube.plugin_sdk`.

::: firecube.plugin_sdk.coerce_to_epoch_s

## See Also

- [Declare The Schema And Index](../guides/plugins/direct-zarr.md)
- [MTG FCI L1C benchmark notebook](../showcase/mtg-fci-l1c-benchmarks.ipynb)
- [Run Parallel Zarr Writes](../operations/parallel-zarr-writes.md)
