# Exceptions

This reference covers the error types exported from `firecube.plugin_sdk` and
from `firecube.errors`. The section
[Errors Of The Python Door](#errors-of-the-python-door) lists the
Firecube-specific errors that a call of `firecube.Product` raises.
Ingestor-layer errors inherit from `IngestorError`. `ManifestError`,
`SchemaDriftError`, and `StorageError` are shared error types that
`firecube.plugin_sdk` re-exports.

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

## Errors Of The Python Door

These are the Firecube-specific errors that the module `firecube.errors` exports. The built-in exceptions that a call documents, for example `ValueError`, stay the built-ins and are not in this module. The module contract is in the docstring of `firecube.errors`.

::: firecube.errors.FirecubeError

::: firecube.errors.ArchiveClaimError

::: firecube.errors.ArchiveConversionError

::: firecube.errors.ArchiveRefusedError

::: firecube.errors.AttributeClassError

::: firecube.errors.BackupChainError

::: firecube.errors.ClaimConflictError

::: firecube.errors.ConfigurationError

::: firecube.errors.ControlPlaneCorruptionError

::: firecube.errors.CrosswalkRefusedError

::: firecube.errors.ExclusiveMaintenanceRefusedError

::: firecube.errors.GroupNotFoundError

::: firecube.errors.IndexRecordError

::: firecube.errors.LayoutRefusedError

::: firecube.errors.LayoutUnknownError

::: firecube.errors.ManifestError

::: firecube.errors.MetadataConsolidationRefusedError

::: firecube.errors.MetadataStateError

::: firecube.errors.MigrationPlanError

::: firecube.errors.MigrationRefusedError

::: firecube.errors.MissingProductNameError

::: firecube.errors.NoCatalogableGroupsError

::: firecube.errors.NotAGroupError

::: firecube.errors.ProductLabelConflictError

::: firecube.errors.ProductLabelMismatchError

::: firecube.errors.ProductLabelMissingError

::: firecube.errors.ProductUnderMaintenanceError

::: firecube.errors.RechunkRefusedError

::: firecube.errors.RechunkVerificationError

::: firecube.errors.ReleaseConflictError

::: firecube.errors.ReleaseNotFoundError

::: firecube.errors.ReleaseNotPinnedError

::: firecube.errors.ReleaseNotReadyError

::: firecube.errors.ReleaseRefusedError

::: firecube.errors.RemovedConfigKeyError

::: firecube.errors.ResolvedIndexAttrsConflictError

::: firecube.errors.ResolvedIndexConflictError

::: firecube.errors.ResumeConflictError

::: firecube.errors.RevisionReaderNotBoundError

::: firecube.errors.RunAlreadyTerminalError

::: firecube.errors.SchemaDriftError

::: firecube.errors.SlotPlanBlockedError

::: firecube.errors.SlotPlanCeilingError

::: firecube.errors.SlotPlanError

::: firecube.errors.SlotWindowError

::: firecube.errors.SnapshotRestoreRefusedError

::: firecube.errors.StacApiError

::: firecube.errors.StacSearchError

::: firecube.errors.StalePlanAfterDeletionError

::: firecube.errors.StalePlanError

::: firecube.errors.StepIdentityError

::: firecube.errors.StepPreconditionError

::: firecube.errors.StorageError

::: firecube.errors.UnknownSourceSchemeError

::: firecube.errors.UnparseableSpanBoundsError

::: firecube.errors.UpgradeRefusedError

::: firecube.errors.UpgradeVerificationError

::: firecube.errors.ZarrFormatRefusedError

## See Also

- [Discovery failure modes](parallelism.md#firecube.plugin_sdk.TimeAxis.discovered)
- [`build_write_intents`](templates.md#firecube.plugin_sdk.DirectZarrIngestor.build_write_intents)
- [Declare The Schema And Index](../guides/plugins/direct-zarr.md)
