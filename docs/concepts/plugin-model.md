# How A Plugin Runs

This page is for a plugin author who wants to know what Firecube does around the plugin code. After it, you can place each hook in the run and say which side owns which decision.

## The Split Of Work

A plugin owns the meaning of the product. It knows how to find the source files, how to read them and what the product looks like.

Firecube owns everything around that meaning. It reads the options, discovers and batches the items, writes the output and records the run. It also keeps the claims and the run records in the `.firecube/` directory of the product.

The split has one consequence. A plugin never writes to the store itself, and it never records a run. A template class turns the data that the plugin returns into writes.

## What A Template Adds

A template class is a `BaseIngestor` that already implements the batch step. Each template fixes what the plugin returns.

- `GenericZarrIngestor` asks for one `xarray.Dataset` for each group and batch.
- `GenericParquetIngestor` asks for one table for each group and batch.
- `DirectZarrIngestor` asks for the array schema, the index and a list of write intents.

A custom pipeline subclasses `BaseIngestor` and implements the batch step itself. It then owns the writes. The guide [Custom Pipeline Plugins](../guides/plugins/base-ingestor.md) states what that costs.

## The Order Of The Hook Calls

For each run, Firecube calls the hooks in this order. The hooks are in the [Hooks & Lifecycle reference](../reference/hooks.md).

1. Firecube validates the options. A `DirectZarrIngestor` also binds the index that `index_spec` declares and validates the schema. Firecube does this before it writes anything.
2. Firecube calls `discover_source_files` once.
3. Firecube plans the batches. For each item it calls `filter_item`, then `item_size_bytes`. For each batch it calls `get_batch_groups`.
4. Firecube calls `on_pipeline_start` once.
5. For each batch, the template runs the batch step. The batch step calls these hooks of the plugin: `batch_setup`, `prepare_batch_data`, the hook that builds the output, `cleanup_batch_data` and `batch_teardown`.
6. After each batch, Firecube calls `on_batch_success` or `on_batch_failure` on the main thread.
7. Firecube completes the output and writes the terminal record of the run.

A dry run stops after step 3. It calls only the planning hooks, and it processes no batch.

## Where The Hooks Run

The batch step can run in worker threads when `pipeline_workers` is 2 or more. The hooks `on_pipeline_start`, `on_batch_success` and `on_batch_failure` always run on the main thread.

A `GenericZarrIngestor` commits its appends in the order of the batches, even with several workers. The workers run `prepare_batch_data` in parallel. The host stops at the first failed batch, so no append lands past a gap.

Inside the batch step, `cleanup_batch_data` and `batch_teardown` run in a `finally` block. They run when the batch succeeds and when it fails.

## What A Hook Receives

The hooks that [Hooks & Lifecycle](../reference/hooks.md) documents receive a `PluginContext`, except three. `item_size_bytes`, `slice_meta_keys` and `catalog_group_info` take no context. Two helpers take a `RuntimeIngestContext`: `resolve_output_uri` and `default_aggregate_metrics`. `resolve_output_uri` also accepts a `PluginContext`. This page makes no claim about the internal methods of the engine.

The `PluginContext` is read-only. It carries the source locations, the target, the options and the write mode. It also carries the slot window of the run and the telemetry sink.

A plugin reports metrics and spans only through `ctx.telemetry`. Firecube owns the exporters and the log handlers.

The reference [Context & Results](../reference/context.md) lists every member.

## What Changes In A Custom Pipeline

The template classes call `batch_setup` and `batch_teardown` around the batch step. A direct `BaseIngestor` subclass has no such wrapper. Call the two hooks in the batch step. Keep the teardown in a `finally` block.

A custom pipeline also gets none of the write claims that the Zarr and Parquet templates take. It must coordinate its own writes.

## Next Steps

- **[Plugin Development Overview](../guides/plugins/index.md)**: choose the class that fits the product
- **[Hooks & Lifecycle](../reference/hooks.md)**: look up each hook
- **[Plugin Extensions](../guides/plugins/extensions.md#custom-pipeline-lifecycle)**: call the lifecycle hooks of a mixin from a custom pipeline
