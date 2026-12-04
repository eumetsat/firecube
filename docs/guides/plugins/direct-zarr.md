# Declare The Schema And Index

## Goal

This guide is for plugin authors who use `DirectZarrIngestor` for slot-based
parallel ingestion. Many workers then write disjoint slices of one Zarr
product at the same time.

Declare the time axis of the product once. Firecube plans slot ranges that
cover whole stored units and pre-allocates the store. Each worker owns its
slice without coordination at write time.

The plugin contract is four hooks:

- `index_spec(ctx)` declares the indexed time axis.
- `inspect_item(item, ctx)` returns `ItemInfo(coordinate=...)`.
- `zarr_schema(ctx)` declares the arrays.
- `build_write_intents(batch, ctx)` emits `WriteIntent` objects.

Firecube resolves the declared index once, sizes arrays from
`resolved_index(ctx).size(group)`, and then applies the emitted write intents.

## Prerequisites

This guide assumes the vocabulary of indexed writes. Read these first, in
this order:

1. [DirectZarrIngestor write model](../../concepts/output-formats/zarr/direct-region.md) — what a write intent is.
2. [Time Axes And Coordinate Ownership](../../concepts/output-formats/zarr/time-axes.md) — the time axes and the coordinate owner.
3. [Index Specification](../../reference/index-specification.md) — `TimeAxis`, `IndexSpec`, and `ItemInfo`.
4. [How Parallel Writes Stay Safe](../../concepts/parallel-writes/index.md) — when slot-range workers are the right model.
5. [ChunkManager Records](../../concepts/control-plane.md) — the claims that keep workers apart.

Running several workers, preallocating the store, and planning slot ranges is
an operator workflow: [Run Parallel Zarr Writes](../../operations/parallel-writes/run.md).
A plugin created with `firecube plugins create --template zarr --write-strategy zarr-python`
and installed as in [Install Your Plugin](install-a-plugin.md) is the starting point.

## Choose The Time Axis

Declare the axis with a `TimeAxis` constructor. Pick the row that matches your
product:

| Your product | Constructor |
|---|---|
| Fixed cadence, real timestamps can be slightly off the nominal slot time (most sensors) | [`TimeAxis.observed(...)`](../../reference/index-specification.md#index-types) |
| Fixed cadence, every timestamp is exactly `epoch + n * cadence` | [`TimeAxis.grid(...)`](../../reference/index-specification.md#index-types) |
| Unevenly spaced, all timestamps known before ingestion | [`TimeAxis.explicit(...)`](../../reference/index-specification.md#firecube.plugin_sdk.TimeAxis.explicit) |
| Unevenly spaced, timestamps only known after reading the source files | [`TimeAxis.discovered(...)`](../../reference/index-specification.md#firecube.plugin_sdk.TimeAxis.discovered) |

The first row is the common case and is what the example below uses. The
last row has its own guide:
[Discover The Time Axis](direct-zarr-auto.md). To
understand what each choice means for the stored coordinate values and for
write verification, read
[Time Axes And Coordinate Ownership](../../concepts/output-formats/zarr/time-axes.md).
Products whose items map to an integer position instead of a timestamp
declare `IntegerAxis`. See the
[Index Specification Reference](../../reference/index-specification.md#firecube.plugin_sdk.IntegerAxis).

## Implement The Plugin

Follow [Create A Plugin](create-a-plugin.md), choose the `zarr` template with the `zarr-python` write strategy, and keep the generated registration and product name. The generated plugin is the listing below with `read_product_item` unimplemented. Adapt `index_spec` and `zarr_schema` to the product's time axis and arrays.

The example ingests NetCDF granules that each carry one observation time and
four sample values. Only `read_product_item` knows that format: swap its body
for the product's real reader and everything below it stays the same.

```python
from pathlib import Path
from typing import ClassVar

import numpy as np
import xarray as xr

from firecube.plugin_sdk import (
    DirectZarrIngestor,
    IndexedWrite,
    IndexSpec,
    ItemInfo,
    PipelineBatch,
    PluginContext,
    TimeAxis,
    WriteIntent,
    ZarrArraySpec,
    ZarrGroupSpec,
    register_ingestor,
)


def read_product_item(path: Path) -> tuple[np.datetime64, np.ndarray]:
    """Read one granule: its observation time and its four sample values."""
    with xr.open_dataset(path) as product:
        timestamp = product["time"].values[0]
        values = product["value"].values.astype(np.float32)
    return timestamp, values


@register_ingestor("my_plugin")
class MyPlugin(DirectZarrIngestor):
    PRODUCT_NAME: ClassVar[str] = "my_product"

    def index_spec(self, ctx: PluginContext) -> IndexSpec | None:
        _ = ctx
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

    def zarr_schema(self, ctx: PluginContext) -> list[ZarrGroupSpec]:
        n_times = self.resolved_index(ctx).size("data")
        return [
            ZarrGroupSpec(
                group="data",
                coord_names=frozenset({"timestamp"}),
                arrays=[
                    ZarrArraySpec(
                        name="timestamp",
                        shape=(n_times,),
                        dtype="datetime64[ns]",
                        chunks=(24,),
                        dimension_names=("timestamp",),
                    ),
                    ZarrArraySpec(
                        name="value",
                        shape=(n_times, 4),
                        dtype=np.float32,
                        chunks=(1, 4),
                        dimension_names=("timestamp", "sample"),
                    ),
                ],
            )
        ]

    def inspect_item(self, item: object, ctx: PluginContext) -> ItemInfo | None:
        timestamp, values = read_product_item(ctx.materialize(item))
        if values.shape != (4,):
            raise ValueError(f"Expected four sample values, got {values.shape}")
        return ItemInfo(coordinate=timestamp)

    def build_write_intents(
        self,
        batch: PipelineBatch,
        ctx: PluginContext,
    ) -> list[WriteIntent | IndexedWrite]:
        out: list[WriteIntent | IndexedWrite] = []
        for item in batch.items:
            timestamp, values = read_product_item(ctx.materialize(item))
            out.append(
                IndexedWrite.slot(
                    group="data",
                    array="value",
                    coordinate=timestamp,
                    data=values,
                )
            )
        return out
```

`inspect_item` returns the real observation timestamp, not a rounded slot
time. Firecube maps it to a slot and stores the observed value in the
coordinate array.

Each `IndexedWrite` carries the raw `coordinate=`. Firecube resolves the slot
index, raises `IndexedWriteCompilationError` for any timestamp it cannot map,
and emits the slot's time-coordinate verify-write for you. Append
`WriteIntent.static(...)` items to the same list for arrays that never move
with the time axis, such as latitude and longitude grids. Every element must
target a declared group and array. To write more than one group, declare one
`ZarrGroupSpec` per group and name the group on each write. Firecube derives
the group set from the schema, so do not override `get_batch_groups` on this
template. To write at the store root instead, see
[Write The Cube At The Store Root](#write-the-cube-at-the-store-root).

### Choose A Write Factory

| Path | Factory | Use |
|---|---|---|
| Common path | `IndexedWrite.slot(...)` | One whole slot keyed by timestamp. Firecube resolves the slot. |
| Common path | `IndexedWrite.region(...)` | Part of one slot keyed by timestamp. `y_slice` selects the first axis after time in an array of rank 3 or more, such as one member of an ensemble cube. |
| Common path | `WriteIntent.static(...)` | Arrays that do not share the indexed axis. |
| Advanced path | `WriteIntent.slot(...)` / `WriteIntent.region(...)` | Writes with a self-resolved `index=`. |
| Advanced path | `WriteIntent.coordinate(...)` | Explicit coordinate writes (auto-emitted otherwise). |
| Escape hatch | `WriteIntent(...)` | Only when no factory fits. |

### Advanced: Resolve Indexes Yourself

If you need the slot index in hand, resolve it yourself. This applies to
cross-item logic, custom slicing and a write whose index does not come from a
coordinate. Return plain `WriteIntent` elements:

```python
index = self.resolved_index(ctx).position("data", timestamp)
out.append(WriteIntent.coordinate(group="data", index=index, value=timestamp))
out.append(WriteIntent.slot(group="data", array="value", index=index, data=values))
```

On this path you also emit the coordinate write explicitly. Firecube
auto-emits it only for slots it resolved from `IndexedWrite` elements. Both
element types mix freely in one returned list. See
[Plugin Templates](../../reference/templates.md#firecube.plugin_sdk.DirectZarrIngestor.build_write_intents) for
the full contract.

### Write The Cube At The Store Root

To write the arrays at the root of the store, follow
[Write The Cube At The Store Root](multi-group-writes.md#write-the-cube-at-the-store-root).

### Pick Chunks For Pod-Written Arrays

The example declares `chunks=(24,)` for the time coordinate `timestamp`. A time
coordinate that declares chunks constrains the slot ranges. Each slot range
must then start and end on a multiple of 24 slots. Plan the ranges with
`firecube zarr slots`. The defaults and the way to override them are in
[Configure Zarr Chunking](configure-zarr-chunking.md#in-a-directzarringestor-schema).
To plan one slot for each range, see
[Use One-Slot Ranges](configure-zarr-chunking.md#use-one-slot-ranges).

### Per-Slot Scalars

To store a value that you know per slot from the item header, such as a
platform position, declare an engine-owned array with `engine_owned=True`.
Workers never write it. The steps are in
[Declare Engine-Owned Arrays](declare-engine-owned-arrays.md).

## Verify

Run one ingest against a small input and verify the store:

```bash
firecube ingest my_plugin \
  --input-data "file://$PWD/path/to/input" \
  --target file:///tmp/my_product.zarr \
  --product-name my_product \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode direct
```

The run should create the target store, write the declared arrays, and report no schema or index errors.

## Run It Again

A second run that covers slots of an earlier run fails unless you pass
`--option resume_existing=true` or `--option force_reingest=true`. The options,
their effects and their limits are in
[Re-Running A Product](../../concepts/output-formats/zarr/rerun.md).
In staged write mode, a partial rewrite of a stored unit is in
[Staged Runs](../../concepts/parallel-writes/stored-units.md#staged-runs).
A message that a staged run refuses is in
[Refusals Of A Staged Run](../../operations/parallel-writes/fix-refused-slot-range.md#refusals-of-a-staged-run).

## Run It In Parallel

The serial run above is the smoke test. To run one worker for each slot range,
follow [Run Parallel Zarr Writes](../../operations/parallel-writes/run.md). Plan
the ranges with `firecube zarr slots`, so that each worker owns whole stored
units. The reason is in
[Stored Units](../../concepts/parallel-writes/stored-units.md). The
[MTG FCI L1C benchmark notebook](../../showcase/mtg-fci-l1c-benchmarks.ipynb)
reproduces a parallel setup with real observations.

## Common Mistakes

| Mistake | Fix |
|---|---|
| Replacing `index_spec` with the old slot-era hooks | Declare the time axis in `IndexSpec` and derive indexes from `ResolvedIndex`. |
| Returning raw source indexes from `inspect_item` | Return `ItemInfo(coordinate=...)` and let Firecube resolve the slot index. |
| Returning rounded slot times from `inspect_item` with `TimeAxis.observed` | Return the real observation timestamp. Firecube does the slot mapping. |
| Sizing arrays from the input files | Use `resolved_index(ctx).size(group)` in `zarr_schema`. |
| Importing private runtime modules | Import from `firecube.plugin_sdk`. |
| Writing a per-slot scalar from every worker into a shared chunk | Declare the array `engine_owned=True`. See [Declare Engine-Owned Arrays](declare-engine-owned-arrays.md). |
| Starting workers with ranges that split a stored chunk or shard | Plan ranges with `firecube zarr slots`. |
| Calling `.position()` for every write by hand | Return `IndexedWrite` elements with `coordinate=` and let Firecube resolve the slot. |

## Next Steps

- **[Declare Engine-Owned Arrays](declare-engine-owned-arrays.md)** - store a per-slot scalar that workers never write
- **[Run Parallel Zarr Writes](../../operations/parallel-writes/run.md)** - preallocate, slot planning, and worker fan-out
- **[Slot-Based Parallelism: MTG FCI L1C](../../showcase/mtg-fci-l1c-benchmarks.ipynb)** - reproduce a parallel ingestion benchmark
- **[DirectZarrIngestor (Region)](../../concepts/output-formats/zarr/direct-region.md)** - the write model, time-axis regimes, and coordinate ownership
- **[Index Specification Reference](../../reference/index-specification.md)** - `TimeAxis`, `IndexSpec`, and `ResolvedIndex` types
- **[Plugin Templates](../../reference/templates.md)** - full template surface
