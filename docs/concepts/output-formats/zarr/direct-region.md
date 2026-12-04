# DirectZarrIngestor (Region)

Plugin authors who decide whether [`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] fits a product learn here how direct writes place data. After this page, you know which part of Firecube does which job.

[`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] places data at absolute indexes in declared Zarr arrays. It does not use the shared end-of-group cursor of a dataset append. This makes precise indexed writes possible. It is also the base for several processes that write disjoint ranges of one group.

The plugin emits write intents and does not return an `xarray.Dataset`. Firecube applies the intents through `zarr-python`.

## How Direct Writes Work

The plugin declares the time axis, the Zarr groups and the arrays of the product. Firecube resolves the axis into a slot index. It creates the missing arrays or validates the existing schema. It materializes the coordinate values.

For each batch, the plugin returns write intents for specific arrays and indexes. Firecube validates the intents, applies them and records the run.

<figure markdown="span">
  ![DirectZarrIngestor converts source values into indexed writes, region writes and static writes. Firecube applies them to a Zarr schema that the plugin declares.](../../../assets/images/firecube-direct-zarr-region-light.svg#only-light){ width="820" }
  ![DirectZarrIngestor converts source values into indexed writes, region writes and static writes. Firecube applies them to a Zarr schema that the plugin declares.](../../../assets/images/firecube-direct-zarr-region-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">Direct writes replace the append cursor with explicit indexed placement.</figcaption>
</figure>

## Schema And Write Intents

The schema defines the shape, the chunks, the dimensions, the data type and the attributes of each array. A write intent describes one write. Three groups of factories create intents:

| Factory | Keyed by | Use |
|---|---|---|
| [`IndexedWrite.slot`][firecube.plugin_sdk.IndexedWrite.slot], [`IndexedWrite.region`][firecube.plugin_sdk.IndexedWrite.region] | A timestamp | The common path. Firecube resolves the slot index. |
| [`WriteIntent.slot`][firecube.plugin_sdk.WriteIntent.slot], [`WriteIntent.region`][firecube.plugin_sdk.WriteIntent.region], [`WriteIntent.coordinate`][firecube.plugin_sdk.WriteIntent.coordinate] | A slot index | The advanced path. The plugin resolves the index. |
| [`WriteIntent.static`][firecube.plugin_sdk.WriteIntent.static] | None | An array without the indexed axis. A later run must supply identical bytes. |

[`WriteIntent`][firecube.plugin_sdk.WriteIntent] lists the arguments of each factory. The plugin owns the mapping from source data to writes. Firecube owns the schema setup, the validation, the storage access, the write coordination and the run tracking.

## A Declared Axis And One Write

The sketch comes from the plugin of the [Declare The Schema And Index](../../../guides/plugins/direct-zarr.md#implement-the-plugin) guide. It was not run here. The first hook declares a time axis. The second hook returns one write for each granule:

```python
def index_spec(self, ctx: PluginContext) -> IndexSpec | None:
    return IndexSpec(
        name="my_product_v1",
        groups={
            "data": TimeAxis.observed(
                coordinate="timestamp",
                epoch="2024-01-01T00:00:00Z",
                cadence_s=600,
                end_date="2024-01-08T00:00:00Z",
            ),
        },
    )


def build_write_intents(self, batch: PipelineBatch, ctx: PluginContext):
    out = []
    for item in batch.items:
        timestamp, values = read_product_item(ctx.materialize(item))
        out.append(
            IndexedWrite.slot(group="data", array="value", coordinate=timestamp, data=values)
        )
    return out
```

The axis has 1008 slots, one every 600 seconds for 7 days. Each granule carries its own timestamp. Firecube maps the timestamp to a slot. [Time Axes And Coordinate Ownership](time-axes.md) explains the mapping.

## Serial Store Growth

A serial direct-write store does not need a known final indexed extent. An indexed array can start at length zero. Firecube grows it when an intent targets a later index. Static arrays are created at their declared shape.

A fixed, preallocated extent is required only when the plugin opts into slot-range parallelism. [How Parallel Writes Stay Safe](../../parallel-writes/index.md) explains that model.

## What's Next

- **Task:** [Declare The Schema And Index](../../../guides/plugins/direct-zarr.md) shows how to implement the axis, schema and write hooks.
- **Task:** [Preallocate A Product](../../../operations/parallel-writes/preallocate.md) plans and creates the arrays for parallel workers.
- **Next concept:** [Time Axes And Coordinate Ownership](time-axes.md) explains the [`TimeAxis`][firecube.plugin_sdk.TimeAxis] constructors.
- **Next concept:** [Re-Running A Product](rerun.md) explains a second run on one product.
- **Next concept:** [How Parallel Writes Stay Safe](../../parallel-writes/index.md) explains the slot-range safety model.
