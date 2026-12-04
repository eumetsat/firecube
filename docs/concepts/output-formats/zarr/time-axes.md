# Time Axes And Coordinate Ownership

Plugin authors who choose a [`TimeAxis`][firecube.plugin_sdk.TimeAxis] constructor learn here what each constructor stores in the coordinate array. After this page, you know why only the engine writes that array.

## The Declared Time Axis

The declared time axis decides which values the coordinate array stores. It also decides which part of Firecube writes them. A plugin declares the axis as one entry of its [`IndexSpec`][firecube.plugin_sdk.IndexSpec].

## Why Only The Engine Writes The Coordinate

The engine writes every coordinate array that it marked. An ingestion worker never writes one. Workers that wrote their own timestamps into one stored unit would overwrite each other without an error.

A legacy coordinate array has no engine mark. Workers write such an array one slot at a time, and concurrent ranges that share a coordinate chunk can lose timestamps.

Firecube materializes the coordinate values before the workers start. The workers only verify. A write whose timestamp differs from the stored value raises a schema drift error that names the slot and both values. Firecube never merges the two values.

<figure markdown="span">
  ![Preallocate is the single writer of the time coordinate array. Ingest workers write data arrays and only verify coordinate values.](../../../assets/images/firecube-time-axis-ownership-light.svg#only-light){ width="860" }
  ![Preallocate is the single writer of the time coordinate array. Ingest workers write data arrays and only verify coordinate values.](../../../assets/images/firecube-time-axis-ownership-dark.svg#only-dark){ width="860" }
  <figcaption markdown="span">One writer owns the coordinate array. Workers verify.</figcaption>
</figure>

## The Four Regimes

Each constructor commits the product to one regime. Grid and observed have a regular cadence. Explicit and discovered have none. Each sketch shows the declaration and the stored values.

### Grid

Slot `n` stores exactly `epoch + n * cadence_s`. If the extent is fixed, Firecube fills and seals the array without reading source data. A worker timestamp off the grid is refused as drift.

```python
TimeAxis.grid(
    coordinate="timestamp",
    epoch="2024-01-01T00:00:00Z",
    cadence_s=600,
    end_date="2024-01-02T00:00:00Z",
)
# 144 slots: 00:00, 00:10, 00:20, ... 23:50
```

### Observed

Firecube floors each item timestamp onto the cadence to find its slot. The slot stores the real observation time. Without `slot_count` or `end_date` the axis has no fixed extent, and the product is a serial writer.

```python
TimeAxis.observed(
    coordinate="timestamp",
    epoch="2024-01-01T00:00:00Z",
    cadence_s=600,
    slot_count=6,
)
# 6 slots. Items stamped 00:00:02, 00:10:07 and 00:20:04
# fill slots 0, 1 and 2 with exactly those times.
```

### Explicit

The plugin knows the full list of timestamps. Firecube sorts the list, then writes and seals the axis as in the grid regime.

```python
TimeAxis.explicit(
    coordinate="timestamp",
    values=["2024-01-01T00:00:00Z", "2024-01-01T00:07:00Z", "2024-01-01T01:30:00Z"],
)
# 3 slots: 00:00, 00:07, 01:30
```

### Discovered

The timestamps live inside the source files. Firecube runs [`inspect_item`][firecube.plugin_sdk.DirectZarrIngestor.inspect_item] on every item before any write, sorts the coordinates and builds the axis. It refuses a duplicate or missing coordinate. Resolving the axis before discovery raises [`ExtentUnknownError`][firecube.plugin_sdk.ExtentUnknownError].

```python
TimeAxis.discovered(coordinate="timestamp")
# inspect_item returns the timestamp of each source file.
# The slots hold those timestamps, sorted.
```

Workers receive the axis by a stable reference. [`inspect_item`][firecube.plugin_sdk.DirectZarrIngestor.inspect_item] must be idempotent and independent of the order of items.

## The Trade-Off

A regular axis lets Firecube plan slot ranges from the declaration alone. It also lets a rolling product grow. An irregular axis needs the complete value set first.

In each pair, the first regime is stricter and the second stores what the data says. A stricter regime fails earlier and louder.

## What's Next

- **Task:** [Choose The Time Axis](../../../guides/plugins/direct-zarr.md#choose-the-time-axis) shows how to declare an axis.
- **Next concept:** [Re-Running A Product](rerun.md) explains what a second run keeps, replaces and refuses.
- **Next concept:** [The Resolved Index](resolved-index.md) explains the record that stores the resolved axis.
- **Reference:** [Index Specification Reference](../../../reference/index-specification.md#index-types) lists the constructor signatures.
