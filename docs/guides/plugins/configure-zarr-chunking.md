# Configure Zarr Chunking

## Goal

Set the chunk shape of the arrays your plugin writes. Chunking decides how
much data one read has to fetch. Decide it before the first real run: a
written cube keeps its chunk shape, and appends must match it, so changing
it later means writing a new cube. Without a setting, `GenericZarrIngestor`
lets Zarr pick a shape itself. For a `(2, 720, 1440)` array it chose
`(1, 180, 720)`. `DirectZarrIngestor` has its own default, described below.

| Template | Where the chunk shape comes from |
|---|---|
| `GenericZarrIngestor` | the `zarr_chunk_shape` option |
| `DirectZarrIngestor` | `chunks=` in each `ZarrArraySpec`; the option has no effect |

## On The Command Line

The value is a JSON object keyed by dimension name, so quote the option:

```bash
firecube ingest my_plugin \
  --input-data file:///data/raw \
  --target "file://$PWD/out.zarr" \
  --product-name my_product \
  --write-mode direct \
  --option 'zarr_chunk_shape={"time":5,"lat":90,"lon":180}'
```

## In A Config File

```toml
[plugins.my_plugin]
zarr_chunk_shape = { time = 5, lat = 90, lon = 180 }
```

```bash
firecube --config-file firecube.toml ingest my_plugin ...
```

A `--option` on the command line overrides the file.

## As The Plugin's Default

Subclass the template config and attach it. An operator's `--option` still
wins:

```python
from dataclasses import dataclass, field

from firecube.plugin_sdk import GenericZarrIngestor, ZarrTemplateConfig


@dataclass
class MyZarrConfig(ZarrTemplateConfig):
    zarr_chunk_shape: dict[str, int] | None = field(
        default_factory=lambda: {"time": 64, "lat": 180, "lon": 360}
    )


class MyPlugin(GenericZarrIngestor):
    template_config_class = MyZarrConfig
    ...
```

## Chosen At Run Time

`GenericZarrIngestor` only. When the plugin offers more than one layout,
override `get_zarr_config`. Start from the operator's options and fill only
what they did not set:

```python
LAYOUTS = {
    "maps": {"chunk_shape": {"time": 64, "lat": 180, "lon": 360}},
    "timeseries": {"chunk_shape": {"time": 512, "lat": 15, "lon": 15}},
}


class MyPlugin(GenericZarrIngestor):
    def get_zarr_config(self, ctx):
        zarr_config = super().get_zarr_config(ctx)  # the operator's zarr_* options
        for key, value in LAYOUTS[self.plugin_config.layout].items():
            if f"zarr_{key}" not in ctx.options:
                zarr_config[key] = value
        return zarr_config
```

The returned key is the writer's name, `chunk_shape`, not the option name.
Returning `{**super().get_zarr_config(ctx), **preset}` would silently discard
what the operator passed.

## In A `DirectZarrIngestor` Schema

```python
ZarrArraySpec(
    name="value",
    shape=(n_times, 4),
    dtype=np.float32,
    chunks=(24, 4),
    dimension_names=("timestamp", "sample"),
)
```

For a new worker-written time-indexed array, omit `chunks=` and `shards=` to
use one slot per chunk. Firecube creates the array without sharding. Zarr
selects the other chunk dimensions. Set `chunks=` to choose a chunk shape. Set
`shards=` to choose a shard shape. If you omit `chunks=`, Firecube keeps the
declared shards.

Slot ranges must cover whole stored chunks or shards. This includes the chunks
that a time coordinate declares. See
[Fix A Refused Slot Range](../../operations/parallel-writes/fix-refused-slot-range.md).

Time coordinates and engine-owned arrays use dense chunks by default. Existing
arrays keep their layout. Firecube logs a warning only when it changes the
chunks that Zarr selects by default.

### Use One-Slot Ranges

A one-slot range needs a unit of one slot. Declare a time chunk of 1 and no
shards for each array that the workers write:

```python
ZarrArraySpec(
    name="value",
    shape=(n_times, 4),
    dtype=np.float32,
    chunks=(1, 4),
    dimension_names=("timestamp", "sample"),
)
```

If you declare neither `chunks=` nor `shards=`, a new worker-written array has
a time chunk of 1 and no shards.

A time coordinate that declares chunks also sets the range size. Declare no
chunks for it, or chunks of 1.

These rules apply to a new array only. Firecube never changes the layout of an
existing array. To change the layout of a product, rechunk it into a new
product. See [Plan And Run A Rechunk](../../operations/zarr/rechunk/plan-and-run.md).

## Verify

```python
import zarr

array = zarr.open_group("out.zarr", mode="r", use_consolidated=False)["default"]["precipitation"]
print(array.chunks)
```

```text
(5, 90, 180)
```

## Common Mistakes

| Mistake | Fix |
|---|---|
| `--option zarr_chunk_shape={"time":5}` without quotes | The shell eats the braces. Quote the whole option. |
| A dimension name the dataset does not have | Use the dataset's own names, for example `latitude` rather than `lat`. |
| `zarr_chunk_shape` on a `DirectZarrIngestor` plugin | It has no effect there. Set `chunks=` in the `ZarrArraySpec`. |
| Slot ranges that split a stored chunk or shard | Plan ranges with `firecube zarr slots`. To allow one-slot ranges, create a new array without sharding and with time chunk 1. See [Use One-Slot Ranges](#use-one-slot-ranges). |
| `get_zarr_config` returns the preset over the operator's options | Fill only the keys absent from `ctx.options`, as above. |

## Next Steps

- **[Stored Units](../../concepts/parallel-writes/stored-units.md)** — why slot ranges must cover whole stored chunks
- **[Configure Zarr Sharding](configure-zarr-sharding.md)** — many chunks in one file
- **[Configure Zarr Compression](configure-zarr-compression.md)** — codecs and levels
- **[Speed Up Zarr Writes](../../operations/tune-performance/speed-up-zarr-writes.md)** — choosing chunk sizes for the reads you expect
