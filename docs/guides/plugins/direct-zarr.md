# Declare The Schema And Index

## Goal

Use `DirectZarrIngestor` when you want slot-based parallel ingestion: many
workers writing disjoint slices of the same Zarr product at the same time,
safely. You declare the product's time axis once, and Firecube plans
chunk-aligned slot ranges, pre-allocates the store, and lets each worker own
its slice without coordination at write time.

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

1. [DirectZarrIngestor write model](../../concepts/output-formats/zarr/direct-region.md) — time axes, coordinate ownership, and what a write intent is.
2. [Index Specification](../../reference/parallelism.md) — `TimeAxis`, `IndexSpec`, and `ItemInfo`.
3. [Parallelism](../../concepts/parallelism.md) — when slot-range workers are the right model.
4. [ChunkManager Records](../../concepts/chunk-management.md) — the claims that keep workers apart.

Running several workers, preallocating the store, and planning slot ranges is
an operator workflow: [Run Parallel Zarr Writes](../../operations/parallel-zarr-writes.md).
A plugin created with `firecube plugins create --template zarr --write-strategy zarr-python`
and installed as in [Install Your Plugin](install-a-plugin.md) is the starting point.

## Choose The Time Axis

Declare the axis with a `TimeAxis` constructor. Pick the row that matches your
product:

| Your product | Constructor |
|---|---|
| Fixed cadence, real timestamps can be slightly off the nominal slot time (most sensors) | [`TimeAxis.observed(...)`](../../reference/parallelism.md#index-types) |
| Fixed cadence, every timestamp is exactly `epoch + n * cadence` | [`TimeAxis.grid(...)`](../../reference/parallelism.md#index-types) |
| Unevenly spaced, all timestamps known before ingestion | [`TimeAxis.explicit(...)`](../../reference/parallelism.md#firecube.plugin_sdk.TimeAxis.explicit) |
| Unevenly spaced, timestamps only known after reading the source files | [`TimeAxis.discovered(...)`](../../reference/parallelism.md#firecube.plugin_sdk.TimeAxis.discovered) |

The first row is the common case and is what the example below uses. The
last row has its own guide:
[Discover The Time Axis](direct-zarr-auto.md). To
understand what each choice means for the stored coordinate values and for
write verification, read the
[DirectZarrIngestor write model](../../concepts/output-formats/zarr/direct-region.md).
Products whose items map to an integer position instead of a timestamp
declare `IntegerAxis`; see the
[Index Specification Reference](../../reference/parallelism.md#firecube.plugin_sdk.IntegerAxis).

## Implement The Plugin

Follow [Create a Plugin](create-a-plugin.md), choose the `zarr` template with the `zarr-python` write strategy, and keep the generated registration and product name. The generated plugin is the listing below with `read_product_item` unimplemented; adapt `index_spec` and `zarr_schema` to the product's time axis and arrays.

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

Each `IndexedWrite` carries the raw `coordinate=`; Firecube resolves the slot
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
| Common path | `IndexedWrite.slot(...)` | One whole slot keyed by timestamp; Firecube resolves the slot. |
| Common path | `IndexedWrite.region(...)` | Part of one slot keyed by timestamp: `y_slice` selects the first axis after time, in arrays of rank 3 or more (for example one member of an ensemble cube). |
| Common path | `WriteIntent.static(...)` | Arrays that do not share the indexed axis. |
| Advanced path | `WriteIntent.slot(...)` / `WriteIntent.region(...)` | Writes with a self-resolved `index=`. |
| Advanced path | `WriteIntent.coordinate(...)` | Explicit coordinate writes (auto-emitted otherwise). |
| Escape hatch | `WriteIntent(...)` | Only when no factory fits. |

### Advanced: Resolve Indexes Yourself

When you need the slot index in hand (cross-item logic, custom slicing, or a
write whose index does not come from a coordinate), resolve it yourself and
return plain `WriteIntent` elements:

```python
index = self.resolved_index(ctx).position("data", timestamp)
out.append(WriteIntent.coordinate(group="data", index=index, value=timestamp))
out.append(WriteIntent.slot(group="data", array="value", index=index, data=values))
```

On this path you also emit the coordinate write explicitly; Firecube
auto-emits it only for slots it resolved from `IndexedWrite` elements. Both
element types mix freely in one returned list. See
[Plugin Templates](../../reference/templates.md#firecube.plugin_sdk.DirectZarrIngestor.build_write_intents) for
the full contract.

### Write The Cube At The Store Root

If the product needs its arrays at the root of the store, declare
`ZarrGroupSpec(group="/")`. Declare no other group. Firecube refuses a schema
that declares the root group beside a named group.

Use `"/"` as the group key in `IndexSpec.groups`, and as the `group=` of every
write. `"/"` and `""` both name the root group.

```python
def zarr_schema(self, ctx: PluginContext) -> list[ZarrGroupSpec]:
    n_times = self.resolved_index(ctx).size("/")
    return [
        ZarrGroupSpec(
            group="/",
            coord_names=frozenset({"timestamp"}),
            attrs={"title": "My product"},
            arrays=[...],
        )
    ]
```

The root group can carry attributes. Firecube refuses these six names,
because the root document also holds the index mirror and the maintenance
stamp. Firecube writes `firecube_release` in no run. It stays reserved because
older stores carry it.

- `firecube_resolved_index`
- `firecube_resolved_index_identity_hash`
- `firecube_slot_index_model`
- `firecube_slot_index_model_identity_hash`
- `firecube_last_modifier`
- `firecube_release`

A DirectZarr ingest without a slot range and `firecube zarr preallocate` write
the attributes of each declared group, the root group included. They write the
declared value over the stored one. This includes a value that an operator
changed with a Zarr metadata revision. An ingest with `--slot-start` and
`--slot-end` on an existing cube keeps the stored group attributes. If a cube
has no attributes, run `firecube zarr preallocate` again to add them. See
[Write A Zarr Metadata Revision](write-a-zarr-metadata-revision.md#know-what-an-ingest-does-to-changed-attributes).

### Pick Chunks For Pod-Written Arrays

The example uses `chunks=(1, 4)` for `value`. That is one slot per chunk, so
`value` does not constrain the slot ranges. The example also declares
`chunks=(24,)` for the time coordinate `timestamp`. A time coordinate that
declares chunks constrains the slot ranges. In this example, each slot range
must start and end on a multiple of 24 slots. Plan the ranges with
`firecube zarr slots`. See
[Configure Zarr Chunking](configure-zarr-chunking.md#in-a-directzarringestor-schema)
for the defaults and how to override them.

### Per-Slot Scalars

Use an engine-owned array for a value that you know per slot from the item
header, such as a platform position. Workers never write it. `firecube zarr
preallocate` writes it once.

Set `engine_owned=True` on a rank-1 time-indexed array. Do not set it on the
time coordinate. The group needs a known time extent.

```python
ZarrArraySpec(
    name="platform_lon",
    shape=(n_times,),
    dtype=np.float64,
    fill_value=float("nan"),
    dimension_names=("timestamp",),
    engine_owned=True,
)
```

Return the scalar of each engine-owned array in `ItemInfo.values` for every
item. Each key must name an engine-owned array. Items that map to the same
slot must agree.

```python
def read_platform_longitude(path: Path) -> float:
    with xr.open_dataset(path) as product:
        return float(product.attrs["platform_lon"])


def inspect_item(self, item: object, ctx: PluginContext) -> ItemInfo | None:
    path = ctx.materialize(item)
    timestamp, _ = read_product_item(path)
    return ItemInfo(
        coordinate=timestamp,
        values={"platform_lon": read_platform_longitude(path)},
    )
```

`build_write_intents` does not change. It still writes only the arrays that
workers write.

For an integer array, `firecube zarr preallocate` refuses these values:

- NaN
- infinity
- a fraction
- a number that is out of range

It refuses the value before it creates or writes any array. The message names
the array, the item, the value and the reason. Firecube can round a finite
float to the dtype of the array.
[`ItemInfo`](../../reference/parallelism.md#firecube.plugin_sdk.ItemInfo)
lists the casting rules and all refusals.

Run `firecube zarr preallocate` with `--input-data` before ingest. Run it once
for the whole product, without slot flags. Rerun it after an interruption or
when new source slots arrive. Do not change the ownership of an array in an
existing product.

Workers reject writes to slots that preallocate did not fill. They do not
compare `ItemInfo.values` during ingest. To check an incoming value, emit a
slot write intent for the array. Firecube compares that value with the stored
value. A mismatch fails the batch.

See [Run Parallel Zarr Writes](../../operations/parallel-zarr-writes.md#1-preallocate-the-product)
for the operator steps and
[`ZarrArraySpec`](../../reference/templates.md#firecube.plugin_sdk.ZarrArraySpec)
for the full field reference.

## Verify

Run one ingest against a small input and confirm the store is written:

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

A second run that covers slots of an earlier run fails unless you pass one of
two options. A run with a slot window disjoint from every earlier span needs
neither. Pass `--option resume_existing=true` to add the slots that are missing. Pass
`--option force_reingest=true` to replace the slots that exist.

A resume skips every slot that an active span of a complete run covers. It
skips the whole slot, also when that run wrote only some of its arrays. A slot
that only a failed or abandoned run touched is written again. A resume with a
slot window works the same way. The run record shows the number of skipped
slots as `timestamps_skipped`.

If you pass both options, `force_reingest` wins and the run skips nothing.
Firecube records each replaced span.

A resume refuses two cases:

- In direct write mode, a write that addresses a slot with a negative time index.
  Emit an absolute index, or use `force_reingest`.
- A store with a damaged event segment of a complete run.

A staged resume can write only some slots of a stored unit that the target
already holds. Firecube then merges the stored cells of the target into the
unit. See [Write Part Of A Stored Unit In Staged Mode](#write-part-of-a-stored-unit-in-staged-mode).

For the reasons behind these rules, see
[Re-Running A Product](../../concepts/output-formats/zarr/direct-region.md#re-running-a-product).

## Write Part Of A Stored Unit In Staged Mode

A stored unit is a shard for a sharded array. Otherwise, it is a chunk. In staged
write mode, a run that is not a slot window can write only part of a stored unit.
This happens in a resume and in a `force_reingest` of some slots. The run
completes, and the cells that the run did not write keep the values that the
target stores.

Firecube merges the cells before the coverage check. It reads the stored object
of the unit once. It copies the stored cells into the workspace cells that the
run did not write. It promotes the merged unit with a conditional put. The put
replaces the object if the object existed at the read. The put creates the object
if it did not. The spans, the coverage and the run record show only the slots
that the run wrote.

Firecube refuses the promotion, and names the key, when the target object changed
after the merge read. If a later merged unit conflicts, earlier merged units can
stay published. On an `s3` target the conditional put is a request that the store
checks. On a local target the put excludes only writers that take the guard file
`.firecube-claims.lock`. A plain Zarr chunk write does not take it, so the put
does not exclude that write.

On a local target the conditional put leaves `.firecube-claims.lock` in the
directory of each merged unit. Snapshot, release, archive and rechunk skip the
file.

A merged unit that is entirely fill is stored as an object, even when the array
does not keep empty chunks. A later direct write of fill to that unit removes the
object, unless `zarr_write_empty_chunks` is on for the array. Release and archive
carry the object into their artifact. A rechunk omits the object from the output
product. If the unit holds a NaN with other bits than the NaN fill, the rechunk
keeps the object to preserve those bits.

### Fix A Staged Refusal

A staged run still refuses some partly written units. Find the cause in the
message, and apply the fix.

| Message | Cause | Fix |
|---|---|---|
| `written only in part` | A write into the unit is strided, or the unit is clipped and the target outgrew it. | Write every cell of the unit, or use `--write-mode direct`. |
| `written only in part` and `offers no conditional write` | The storage driver of the target has no conditional write. | Use `--write-mode direct`. |
| `written only in part` and `MAX_MERGED_UNIT_BYTES` | The decoded unit is above 1073741824 bytes (1 GiB). | Use `--write-mode direct`. |
| `written only in part` and `another layout than the workspace array` | The target array differs in dtype, chunks, shards, codecs, chunk key encoding or fill value. | Use `--write-mode direct`. |
| `staged promotion refused, target untouched` and `the target array has grown into it` | The target array grew into a clipped unit after the run started. | Rerun when the writer of the target ends. |
| `staged promotion refused, target untouched` and `rerun with a fresh workspace` | A workspace object differs from the target, and no write of this run covers it. | Rerun with a fresh workspace. |
| `holds only part of them` | A staged slot window splits a stored unit. | Plan the windows with `firecube zarr slots`. |
| `has no source item for slots` | A staged slot window owns the unit, but its source does not fill the unit. | Supply a source item for every slot of the unit, or use `--write-mode direct`. |

A staged slot window never merges. Firecube refuses both slot-window cases before
the first batch.

## Run It In Parallel

The serial run above is the smoke test. The payoff is the parallel workflow:
preallocate the store, plan chunk-aligned slot ranges, then start one ingest
worker per range. That is an operator workflow with its own page:
[Run Parallel Zarr Writes](../../operations/parallel-zarr-writes.md). The
[MTG FCI L1C benchmark notebook](../../showcase/mtg-fci-l1c-benchmarks.ipynb)
reproduces the parallel setup with a public plugin and real observations.

Each worker must own disjoint ranges of whole stored units. A stored unit is a
shard for a sharded array. Otherwise, it is a chunk. Use `firecube zarr slots`
to plan ranges. In staged mode, a slot window must own every unit it touches and
must fill each unit from its source. A staged slot window never merges. Use
`--write-mode direct` for partial-unit updates in a slot window. See
[Chunk Ownership Refusals](../../operations/parallel-zarr-writes.md#chunk-ownership-refusals)
for the refusals and their fixes.

## Common Mistakes

| Mistake | Fix |
|---|---|
| Replacing `index_spec` with the old slot-era hooks | Declare the time axis in `IndexSpec` and derive indexes from `ResolvedIndex`. |
| Returning raw source indexes from `inspect_item` | Return `ItemInfo(coordinate=...)` and let Firecube resolve the slot index. |
| Returning rounded slot times from `inspect_item` with `TimeAxis.observed` | Return the real observation timestamp; Firecube does the slot mapping. |
| Sizing arrays from the input files | Use `resolved_index(ctx).size(group)` in `zarr_schema`. |
| Importing private runtime modules | Import from `firecube.plugin_sdk`. |
| Writing a per-slot scalar from every worker into a shared chunk | Declare the array `engine_owned=True`; see [Per-Slot Scalars](#per-slot-scalars). |
| Starting workers with ranges that split a stored chunk or shard | Plan ranges with `firecube zarr slots`. |
| Calling `.position()` for every write by hand | Return `IndexedWrite` elements with `coordinate=` and let Firecube resolve the slot. |

## Next Steps

- **[Run Parallel Zarr Writes](../../operations/parallel-zarr-writes.md)** - preallocate, slot planning, and worker fan-out
- **[Slot-Based Parallelism: MTG FCI L1C](../../showcase/mtg-fci-l1c-benchmarks.ipynb)** - reproduce a parallel ingestion benchmark
- **[DirectZarrIngestor (Region)](../../concepts/output-formats/zarr/direct-region.md)** - the write model, time-axis regimes, and coordinate ownership
- **[Index Specification Reference](../../reference/parallelism.md)** - `TimeAxis`, `IndexSpec`, and `ResolvedIndex` types
- **[Plugin Templates](../../reference/templates.md)** - full template surface
