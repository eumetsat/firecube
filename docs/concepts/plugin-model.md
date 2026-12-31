# How A Plugin Runs

Plugin authors learn here what Firecube does around their code and where each hook runs.

A plugin is a class. Firecube calls its hooks during an ingest.

## The Split Of Work

A plugin owns the meaning of the product. Firecube discovers and batches the items, writes the output and records the run. It keeps the claims and run records in `.firecube/`.

<figure markdown="span">
  ![For a template plugin, Firecube discovers and batches source items, the plugin shapes each batch for the product, and Firecube writes and tracks the result.](../assets/images/firecube-plugin-authoring-flow-light.svg#only-light){ width="900" }
  ![For a template plugin, Firecube discovers and batches source items, the plugin shapes each batch for the product, and Firecube writes and tracks the result.](../assets/images/firecube-plugin-authoring-flow-dark.svg#only-dark){ width="900" }
  <figcaption markdown="span">Firecube owns the steps before and after the plugin. The plugin owns the step between them.</figcaption>
</figure>

## Template Responsibilities

A template is a [`BaseIngestor`][firecube.plugin_sdk.BaseIngestor] subclass that already implements the batch step. A plugin extends a template. A plugin does not extend [`BaseIngestor`][firecube.plugin_sdk.BaseIngestor] directly.

[`BaseIngestor`][firecube.plugin_sdk.BaseIngestor] is for a custom pipeline, which is the exception. A custom pipeline implements the batch step itself and owns its writes. The guide [Custom Pipeline Plugins](../guides/plugins/base-ingestor.md) states what that costs.

The three templates differ in what the plugin returns:

- [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] asks for one `xarray.Dataset` for each group and batch. Guide: [Append Datasets To Zarr](../guides/plugins/generic-zarr.md).
- [`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] asks for one table for each group and batch. Guide: [Write Tables To Parquet](../guides/plugins/generic-parquet.md).
- [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] asks for the array schema, the index and a list of write intents. Guide: [Declare The Schema And Index](../guides/plugins/direct-zarr.md).

The example is the plugin of [Install The Example Plugin](../getting-started/learn/install-the-example-plugin.md). It inherits from [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] and implements one hook, [`build_dataset`][firecube.plugin_sdk.GenericZarrIngestor.build_dataset]. The hook opens the source items and returns one `xarray.Dataset`. The excerpt leaves out the imports and the option class.

```python
@register_ingestor("quickstart_plugin")
class QuickstartPluginIngestor(GenericZarrIngestor):
    PRODUCT_NAME: ClassVar[str] = "quickstart_plugin"

    def build_dataset(
        self,
        group: str,
        items: list[Any],
        ctx: PluginContext,
    ) -> xr.Dataset | None:
        _ = group
        if not items:
            return None

        datasets: list[xr.Dataset] = []
        for item in items:
            path = ctx.materialize(item)
            with xr.open_dataset(path) as source:
                datasets.append(source.load())

        return xr.concat(datasets, dim="timestamp").sortby("timestamp")
```

## The Order Of The Hook Calls

Firecube calls the hooks of a run in the order of the figure.

<figure markdown="span">
  ![Firecube calls the hooks of a plugin in order. Planning hooks run first on the main thread. Each batch runs its five batch hooks on a worker thread. The main thread then calls on_batch_success or on_batch_failure.](../assets/images/firecube-plugin-hook-order-light.svg#only-light){ width="900" }
  ![Firecube calls the hooks of a plugin in order. Planning hooks run first on the main thread. Each batch runs its five batch hooks on a worker thread. The main thread then calls on_batch_success or on_batch_failure.](../assets/images/firecube-plugin-hook-order-dark.svg#only-dark){ width="900" }
  <figcaption markdown="span">The hooks of one run in call order. Only the batch hooks run on a worker thread.</figcaption>
</figure>

Firecube validates the options before it writes anything. A [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] also binds the index that [`index_spec`][firecube.plugin_sdk.DirectZarrIngestor.index_spec] declares and validates the schema.

Planning follows. Firecube calls [`discover_source_files`][firecube.plugin_sdk.BaseIngestor.discover_source_files] once. It calls [`filter_item`][firecube.plugin_sdk.BaseIngestor.filter_item] and [`item_size_bytes`][firecube.plugin_sdk.BaseIngestor.item_size_bytes] for each item, and [`get_batch_groups`][firecube.plugin_sdk.BaseIngestor.get_batch_groups] for each batch.

Then Firecube calls [`on_pipeline_start`][firecube.plugin_sdk.BaseIngestor.on_pipeline_start] once and runs the batches. After the last batch, Firecube completes the output and writes the terminal record of the run.

A dry run stops after planning.

## Where The Hooks Run

Every batch runs on a worker thread. When `pipeline_workers` is 1, one batch runs at a time. When it is 2 or more, batches run in parallel. The hooks [`on_pipeline_start`][firecube.plugin_sdk.BaseIngestor.on_pipeline_start], [`on_batch_success`][firecube.plugin_sdk.BaseIngestor.on_batch_success] and [`on_batch_failure`][firecube.plugin_sdk.BaseIngestor.on_batch_failure] always run on the main thread.

A [`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor] commits its appends in the order of the batches, even with several workers. The workers run [`prepare_batch_data`][firecube.plugin_sdk.BaseIngestor.prepare_batch_data] in parallel. The host stops at the first failed batch. No append lands past it.

Do not keep thread-affine state in a batch that discovery or [`on_pipeline_start`][firecube.plugin_sdk.BaseIngestor.on_pipeline_start] created. A batch runs on another thread than those hooks. Do not install a signal handler in a batch. Firecube relies on the main thread to receive Ctrl-C and SIGTERM.

On Ctrl-C and SIGTERM, Firecube waits for the batches in flight and the writes they started. It does not wait for a write that [`on_batch_success`][firecube.plugin_sdk.BaseIngestor.on_batch_success] makes, or for a thread that a plugin starts. Such a write can land after the run is recorded `failed` and after a later start is admitted. [Retries](orchestration/retries.md#interrupt-and-termination) states the full wait.

Inside the batch step, [`cleanup_batch_data`][firecube.plugin_sdk.BaseIngestor.cleanup_batch_data] and [`batch_teardown`][firecube.plugin_sdk.BaseIngestor.batch_teardown] run in a `finally` block, so they also run after a failure.

## The Context Of A Hook

Most hooks receive a [`PluginContext`][firecube.plugin_sdk.PluginContext]. The context is read-only. It carries the inputs of the run and the telemetry sink.

A plugin reports metrics and spans only through [`ctx.telemetry`][firecube.plugin_sdk.PluginContext.telemetry]. Firecube owns the exporters and the log handlers. See [Observability](observability/index.md).

!!! note "Limits"
    A custom pipeline gets none of the write claims that the Zarr and Parquet templates take. It must coordinate its own writes. No template wraps [`batch_setup`][firecube.plugin_sdk.BaseIngestor.batch_setup] and [`batch_teardown`][firecube.plugin_sdk.BaseIngestor.batch_teardown] around its batch step.

## What's Next

- **Task:** [Plugin Development Overview](../guides/plugins/index.md) helps you choose the class that fits the product.
- **Task:** [Custom Pipeline Plugins](../guides/plugins/base-ingestor.md) writes the batch step and calls the lifecycle hooks yourself.
- **Next concept:** [Output Formats](output-formats/index.md) states what each template writes.
- **Reference:** [Hooks & Lifecycle](../reference/hooks.md) lists each hook and its arguments.
- **Reference:** [Context & Results](../reference/context.md) lists every member of the context.
