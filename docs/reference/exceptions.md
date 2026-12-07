# Exceptions

This reference covers the error types exported from `firecube.plugin_sdk`. A plugin raises or catches these errors. Ingestor-layer errors inherit from `IngestorError`. `ManifestError`, `SchemaDriftError`, and `StorageError` are shared error types that `firecube.plugin_sdk` re-exports.

The errors that a call of `firecube.Product` raises are on the [Errors](errors.md) page.

`ExtentUnknownError` is the core resolver error raised when a regular axis has
no fixed extent.

`UnboundedAxisError` is the `ConfigurationError` subclass the engine raises for
the same unbounded-axis case.

`MissingIrregularCoordinateError`, `DuplicateIrregularCoordinateError`, and
`NoDiscoveredItemsError` are raised during `IrregularTimeAxis(values=AUTO)`
discovery.

{{ render_api_summary("firecube.plugin_sdk", [
    "IngestorError",
    "ConfigurationError",
    "ExtentUnknownError",
    "UnboundedAxisError",
    "MissingIrregularCoordinateError",
    "DuplicateIrregularCoordinateError",
    "NoDiscoveredItemsError",
    "IndexedWriteCompilationError",
    "SchemaDriftError",
    "SchemaSizeMismatchError",
    "ManifestError",
    "StorageError",
    "ResumeConflictError",
    "RangeOverlapError",
    "WriteIntentRangeError",
]) }}

## Ingestor Errors

::: firecube.plugin_sdk.IngestorError

::: firecube.plugin_sdk.ConfigurationError

::: firecube.plugin_sdk.ExtentUnknownError

::: firecube.plugin_sdk.UnboundedAxisError

::: firecube.plugin_sdk.SchemaSizeMismatchError

::: firecube.plugin_sdk.ResumeConflictError

::: firecube.plugin_sdk.RangeOverlapError

::: firecube.plugin_sdk.WriteIntentRangeError

## Irregular Axis Discovery Errors

These errors are raised when `IrregularTimeAxis(values=AUTO)` discovery fails.
All three inherit from `ConfigurationError`.

::: firecube.plugin_sdk.MissingIrregularCoordinateError

::: firecube.plugin_sdk.DuplicateIrregularCoordinateError

::: firecube.plugin_sdk.NoDiscoveredItemsError

## Shared Errors

::: firecube.plugin_sdk.ManifestError

::: firecube.plugin_sdk.SchemaDriftError

::: firecube.plugin_sdk.StorageError

## IndexedWrite Compilation Errors

`IndexedWriteCompilationError` is raised when the engine cannot map an
`IndexedWrite.coordinate` to a slot index at compile time.

::: firecube.plugin_sdk.IndexedWriteCompilationError

## See Also

- [Errors](errors.md)
- [Discovery failure modes](index-specification.md#firecube.plugin_sdk.TimeAxis.discovered)
- [`build_write_intents`](templates.md#firecube.plugin_sdk.DirectZarrIngestor.build_write_intents)
- [Declare The Schema And Index](../guides/plugins/direct-zarr.md)
