# Time Axes And Coordinate Ownership

This page is for plugin authors who must choose a `TimeAxis` constructor. After it, you know what each constructor stores in the coordinate array. You also know why only the engine writes that array.

## The Declared Time Axis

The declared time axis decides two things. It decides which values the coordinate array stores. It decides which part of Firecube writes those values.

A plugin declares the axis as one entry of its `IndexSpec`. The values in this snippet are illustrations:

```python
from firecube.plugin_sdk import IndexSpec, TimeAxis

IndexSpec(
    name="my_product_v1",
    groups={
        "data": TimeAxis.observed(
            coordinate="timestamp",
            epoch="2024-01-01T00:00:00Z",
            cadence_s=600,  # example: one slot every 10 minutes
            end_date="2024-01-08T00:00:00Z",
        ),
    },
)
```

## Why Only The Engine Writes The Coordinate

The engine writes every coordinate array that it marked, and an ingestion worker never writes one. A dense coordinate keeps many slots in one stored unit. Workers that wrote their own timestamps would overwrite each other without an error.

A legacy coordinate array has no engine mark. Ingestion workers write such an array one slot at a time. Concurrent ranges that share a coordinate chunk can then lose timestamps.

Firecube therefore materializes the coordinate values before the workers start. The workers only verify. A write whose timestamp differs from the stored value raises a schema drift error. The error names the slot and both values. Firecube never merges the two values.

<figure markdown="span">
  ![Preallocate is the single writer of the time coordinate array. Ingest workers write data arrays and only verify coordinate values. A strip shows what the coordinate array stores in each axis regime.](../../../assets/images/firecube-time-axis-ownership.svg){ width="860" }
  <figcaption markdown="span">One writer for the coordinate array. Workers verify. The strip shows the stored values per regime.</figcaption>
</figure>

## Example: The Four Constructors

The script builds one axis with each constructor and resolves it with `resolve_index_spec`. It prints the number of slots that the axis resolves to. Look at the last two results. A `TimeAxis.discovered` axis has no extent until Firecube reads the source items. The `TimeAxis.grid` call refuses both `slot_count` and `end_date`.

```python
from firecube.plugin_sdk import IndexSpec, TimeAxis, resolve_index_spec


def size(axis):
    spec = IndexSpec(name="demo", groups={"data": axis})
    return resolve_index_spec(spec, time_dim_name="timestamp").size("data")


grid = TimeAxis.grid(
    coordinate="timestamp",
    epoch="2024-01-01T00:00:00Z",
    cadence_s=600,
    end_date="2024-01-02T00:00:00Z",
)
observed = TimeAxis.observed(
    coordinate="timestamp", epoch="2024-01-01T00:00:00Z", cadence_s=600, slot_count=6
)
explicit = TimeAxis.explicit(
    coordinate="timestamp",
    values=["2024-01-01T00:00:00Z", "2024-01-01T00:07:00Z", "2024-01-01T01:30:00Z"],
)
discovered = TimeAxis.discovered(coordinate="timestamp")

print("grid", size(grid))
print("observed", size(observed))
print("explicit", size(explicit))
try:
    print("discovered", size(discovered))
except Exception as exc:
    print("discovered", type(exc).__name__, exc)
try:
    TimeAxis.grid(
        coordinate="timestamp",
        epoch="2024-01-01T00:00:00Z",
        cadence_s=600,
        slot_count=6,
        end_date="2024-01-02T00:00:00Z",
    )
except Exception as exc:
    print("grid both", type(exc).__name__, exc)
```

The script prints:

```text
grid 144
observed 6
explicit 3
discovered ExtentUnknownError irregular axis has no explicit values
grid both ValueError at most one of end_date/slot_count may be set; leave both None for serial-mode without a fixed horizon
```

## The Four Regimes

Each constructor commits the product to one regime. The regimes form two pairs. The first pair has a regular cadence. The second pair has none.

### Grid

[`TimeAxis.grid`](../../../reference/index-specification.md#firecube.plugin_sdk.TimeAxis.grid) states that the nominal grid is the truth. Slot `n` stores exactly `epoch + n * cadence_s`.

If the axis has a fixed extent, Firecube fills and seals the array without reading any source data. A worker timestamp that is off the grid is refused as drift. Choose this regime only when the source guarantees exact slot times.

### Observed

[`TimeAxis.observed`](../../../reference/index-specification.md#firecube.plugin_sdk.TimeAxis.observed) places each item by the regular cadence and stores the real observation time. A sensor rarely stamps a file at the slot boundary. For example, with a 10-minute cadence, an observation can arrive at `00:00:02` or `00:10:07`.

Firecube floors each timestamp onto the cadence to find its slot. The coordinate array keeps the true time. Readers get honest timestamps, and the planner still gets a regular grid.

The engine reads the source items and writes the observed values for a slot window in one step. The workers verify those values.

The extent of the axis comes from `slot_count` or `end_date`. If you set neither, the axis has no fixed extent and the product is a serial writer. A product that has several processes write one group needs a fixed extent.

### Explicit

[`TimeAxis.explicit`](../../../reference/index-specification.md#firecube.plugin_sdk.TimeAxis.explicit) has no regular cadence, and the plugin knows the full list of timestamps. The declaration carries the values. Firecube sorts them, then writes and seals the axis as in the grid regime.

### Discovered

[`TimeAxis.discovered`](../../../reference/index-specification.md#firecube.plugin_sdk.TimeAxis.discovered) has no regular cadence, and the timestamps live inside the source files. It declares `IrregularTimeAxis(values=AUTO)`, the spelling that the reference and the error messages use.

Firecube runs `inspect_item` on every item before any write. It sorts the collected coordinates and builds the axis from them. Duplicate coordinates and a missing coordinate are refused at discovery.

Workers receive the discovered axis by a stable reference. For this reason `inspect_item` must be idempotent and independent of the order of items. Its references must stay valid for the lifetime of the cube.

## The Trade-Off

A regular axis beats an irregular one when the source allows it. A regular axis lets Firecube plan slot ranges from the declaration alone. It also lets a rolling product grow. An irregular axis needs the complete value set first.

In each pair, the first option is stricter and the second is more honest. Grid enforces the nominal times, and observed stores what the instrument measured. Explicit trusts your list, and discovered trusts the data. A stricter regime fails earlier and louder. That is the right behaviour when the guarantee holds.

## Next Steps

- **Task:** [The `DirectZarrIngestor` guide](../../../guides/plugins/direct-zarr.md#choose-the-time-axis) shows how to choose and declare an axis.
- **Next concept:** [Re-Running A Product](rerun.md) explains what a second run keeps, replaces and refuses.
- **Next concept:** [The Resolved Index](resolved-index.md) explains the record that stores the resolved axis.
- **Reference:** [Index Specification Reference](../../../reference/index-specification.md#index-types) lists the constructor signatures.
