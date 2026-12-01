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

- **[`DirectZarrIngestor` Guide](../../../guides/plugins/direct-zarr.md)**: implement the axis, schema and write-intent hooks
- **[Time Axes And Coordinate Ownership](time-axes.md)**: choose a `TimeAxis` constructor
- **[Re-Running A Product](rerun.md)**: resume or force a second run
- **[How Parallel Zarr Writes Stay Safe](parallel-writes.md)**: the slot-range safety model
- **[Slot-Based Parallelism: MTG FCI L1C](../../../showcase/mtg-fci-l1c-benchmarks.ipynb)**: run a public plugin with parallel slot workers
