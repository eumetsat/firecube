# DirectZarrIngestor (Region)

This page is for plugin authors who decide whether `DirectZarrIngestor` fits a product. After it, you understand how direct writes place data and which part of Firecube does which job.

`DirectZarrIngestor` places data at absolute indexes in declared Zarr arrays. It does not use the shared end-of-group cursor of a dataset append. This makes precise indexed writes possible. It is also the base for several processes that write disjoint ranges of one group.

The plugin emits write intents instead of returning an `xarray.Dataset`. Firecube applies the intents through `zarr-python`.

## How Direct Writes Work

The plugin declares the time axis, the Zarr groups and the arrays of the product. Firecube resolves the axis into a slot index. It creates the missing arrays or validates the existing schema. It materializes the coordinate values.

For each batch, the plugin returns write intents for specific arrays and indexes. Firecube validates the intents, applies them and records the run.

<figure markdown="span">
  ![DirectZarrIngestor converts source values into region, slot, coordinate, or static write intents that Firecube applies to a declared Zarr schema.](../../../assets/images/firecube-direct-zarr-region.svg){ width="820" }
  <figcaption markdown="span">Direct writes replace the append cursor with explicit indexed placement.</figcaption>
</figure>

## Schema And Write Intents

The schema defines the shape, the chunks, the dimensions, the data type and the attributes of each array. A write intent describes one write. Each intent comes from one of four factories:

- `WriteIntent.region(...)` writes a spatial region of an array at one slot, with an optional channel.
- `WriteIntent.slot(...)` writes a one-dimensional slice of a time-indexed array at one slot.
- `WriteIntent.coordinate(...)` writes the coordinate value of one slot.
- `WriteIntent.static(...)` writes a non-indexed array once. A later run must supply identical bytes.

[`WriteIntent`](../../../reference/templates.md#firecube.plugin_sdk.WriteIntent) lists the arguments of each factory.

The plugin owns the mapping from source data to writes. Firecube owns the schema setup and validation, the storage access, the write coordination and the run tracking.

## Example: A Declared Axis And One Write Intent

The example is the plugin of the [`DirectZarrIngestor` guide](../../../guides/plugins/direct-zarr.md#implement-the-plugin), registered as `obs_cube`. Firecube does not install `obs_cube`. Build and install the plugin from the guide before you run the command. The excerpt shows the two hooks that matter here. The first hook declares a time axis of 1008 slots. The second hook returns one write intent for each granule.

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

The source directory holds three granules, stamped `00:00:02`, `00:10:07` and `00:20:01`. This command plans the product and writes nothing. Look at the number of items in the window:

```bash
firecube zarr preallocate obs_cube \
  --target file:///data/products/p.zarr \
  --product-name obs_cube \
  --write-mode direct \
  --input-data file:///data/products/granules \
  --dry-run
```

The command prints the resolved index as one JSON line, then one line for the group. This is the second line:

```text
group data: window [0, 1008); policy=observed; items_in_window=3; first=2024-01-01T00:00:02.000000000; last=2024-01-01T00:20:01.000000000; would write observed coord values at their slot indices and stamp firecube_coord_managed
```

A serial `firecube ingest` of the same granules, with `--write-mode direct`, leaves the `value` array at shape `(3, 4)`. The store grows to the slots that the intents address.

## Time Axes And Re-Runs

The declared time axis decides what the coordinate array stores and who writes it. [Time Axes And Coordinate Ownership](time-axes.md) explains the four regimes.

A second run on a product that holds earlier runs follows its own rules. [Re-Running A Product](rerun.md) explains what a re-run keeps, replaces and refuses.

## Serial Store Growth

A serial direct-write store does not need a known final indexed extent. An indexed array can start at length zero. Firecube grows it when an intent targets a later index. Static arrays are created at their declared shape.

A fixed, preallocated extent is required only when the plugin opts into slot-range parallelism. [How Parallel Zarr Writes Stay Safe](parallel-writes.md) explains that model.

## When To Use It

Use `DirectZarrIngestor` when explicit array placement is part of the product contract. Examples are sparse regions, indexed coordinate writes, and static arrays beside indexed data. Use it also when you need slot-range parallel ingestion.

[Zarr](index.md#choose-a-zarr-write-model) compares the write models and states which one fits which product.

## Next Steps

- **Task:** [`DirectZarrIngestor` Guide](../../../guides/plugins/direct-zarr.md) shows how to implement the axis, schema and write-intent hooks.
- **Task:** [Slot-Based Parallelism: MTG FCI L1C](../../../showcase/mtg-fci-l1c-benchmarks.ipynb) runs a public plugin with parallel slot workers.
- **Next concept:** [Time Axes And Coordinate Ownership](time-axes.md) explains the `TimeAxis` constructors.
- **Next concept:** [Re-Running A Product](rerun.md) explains a second run on one product.
- **Next concept:** [How Parallel Zarr Writes Stay Safe](parallel-writes.md) explains the slot-range safety model.
