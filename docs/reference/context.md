# Context & Results

This reference covers the context object passed to plugin hooks, the storage
sessions it exposes, batch inputs, and the result and metrics types. Import
all symbols from `firecube.plugin_sdk`.

{{ render_api_summary("firecube.plugin_sdk", [
    "PluginContext",
    "StorageContext",
    "ExecutionParams",
    "PipelineBatch",
    "PipelineRunState",
    "IngestResult",
    "PipelineResult",
    "OutputPaths",
    "ResultMetrics",
    "PipelineMetrics",
    "StorageMetrics",
]) }}

## PluginContext

::: firecube.plugin_sdk.PluginContext
    options:
        show_bases: false
        members:
          - sources
          - source
          - target
          - in_memory
          - output_format
          - execution
          - storage
          - temp_root
          - force_reingest
          - incremental
          - dry_run
          - telemetry
          - options
          - run_id
          - option
          - materialize

## StorageContext

::: firecube.plugin_sdk.StorageContext
    options:
        show_bases: false

## ExecutionParams

::: firecube.plugin_sdk.ExecutionParams
    options:
        show_bases: false

## Batch Input

`GenericParquetIngestor` and `DirectZarrIngestor` receive a `PipelineBatch`.
`GenericZarrIngestor` receives the batch's source items directly.

::: firecube.plugin_sdk.PipelineBatch

## Run State

::: firecube.plugin_sdk.PipelineRunState

## Results

::: firecube.plugin_sdk.IngestResult

::: firecube.plugin_sdk.PipelineResult

::: firecube.plugin_sdk.OutputPaths

## Metrics

::: firecube.plugin_sdk.ResultMetrics

::: firecube.plugin_sdk.PipelineMetrics

::: firecube.plugin_sdk.StorageMetrics

## See Also

- [Templates](templates.md)
- [Hooks & Lifecycle](hooks.md)
