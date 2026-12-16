# Plugin Extensions

## Goal

Add an optional processing capability to an existing plugin without changing
its output contract. A gridding function bins irregular samples onto a regular
latitude/longitude or HEALPix axis. Call a gridding function directly for a data
transformation. Use a mixin with the
[`batch_setup`][firecube.plugin_sdk.BaseIngestor.batch_setup] and
[`batch_teardown`][firecube.plugin_sdk.BaseIngestor.batch_teardown] hooks for
lifecycle behavior.

| Extension | Use it when |
|---|---|
| Lat/lon gridding | Irregular geolocated samples must be binned onto a regular latitude/longitude grid. |
| HEALPix gridding | Geolocated samples must be binned onto a fixed or data-derived HEALPix cell axis. |

These are advanced additions to an authoring class. They do not replace
`GenericZarrIngestor`, `GenericParquetIngestor`, `DirectZarrIngestor`, or the
custom pipeline contract.

## Custom Pipeline Lifecycle

A mixin adds lifecycle behavior through the cooperative
[`batch_setup`][firecube.plugin_sdk.BaseIngestor.batch_setup] and
[`batch_teardown`][firecube.plugin_sdk.BaseIngestor.batch_teardown] hooks. Each
hook calls `super()` so that every class in the chain runs.

[`GenericZarrIngestor`][firecube.plugin_sdk.GenericZarrIngestor],
[`GenericParquetIngestor`][firecube.plugin_sdk.GenericParquetIngestor] and
[`DirectZarrIngestor`][firecube.plugin_sdk.DirectZarrIngestor] call the hooks
around each batch. A direct [`BaseIngestor`][firecube.plugin_sdk.BaseIngestor]
subclass owns `_process_batch()` and does not receive this wrapper. Call the
hooks yourself and guarantee teardown when the class chain defines them:

```python
def _process_batch(self, batch: PipelineBatch, ctx: PluginContext) -> PipelineResult:
    self.batch_setup(ctx)
    try:
        ...
    finally:
        self.batch_teardown(ctx)
```

All three templates call teardown after batch processing, including failures,
once setup has succeeded. If [`batch_setup`][firecube.plugin_sdk.BaseIngestor.batch_setup]
itself raises, it must release any resources it acquired before the error.

## Manage Temporary Readers

Reading archives is covered in [Discover Zipped Data](discover-zipped-data.md).
For resources that must outlive one function call, register an `ExitStack`
with [`BatchResourceRegistry`](../../reference/core-utilities.md#firecube.plugin_sdk.BatchResourceRegistry)
so readers close before their scratch files are removed.

## Use The Gridding Extensions

The gridding extensions are functions, not mixins:

```python
from firecube.ingestor.extensions import grid

binner = grid.build_latlon_binner(
    lat=latitude,
    lon=longitude,
    grid_spacing=0.1,
    bounds=product_bounds,
)
values = grid.regrid_with_binner(binner=binner, data=source_values)
```

Provide `bounds` when every batch must use the same regular grid. Without
bounds, the extension derives the grid extent from the supplied coordinates.

HEALPix helpers live in `firecube.ingestor.extensions.healpix`. Add the optional
dependency to the plugin project before using them:

```bash
uv add 'firecube[healpix]'
```

Use `target_cells` when every batch must share one HEALPix cell axis. Without
it, `build_healpix_binner()` derives the occupied cells from the input.

## Common Mistakes

| Mistake | Fix |
|---|---|
| A custom `_process_batch()` that never tears down | Call `batch_setup()` and `batch_teardown()` yourself, with teardown in `finally`. |
| Gridding without `bounds` when batches must share one grid | Pass `bounds`, or `target_cells` for HEALPix, so every batch uses the same axis. |
| Importing the HEALPix helpers without the extra | Add `firecube[healpix]` to the plugin project first. |

## Next Steps

- **[Custom Pipeline Plugins](base-ingestor.md)** — own the complete batch
  result and output coordination
- **[Append Datasets To Zarr](generic-zarr.md)** — produce ordered datasets
- **[Write Tables To Parquet](generic-parquet.md)** — produce tables
- **[Extensions](../../reference/extensions.md)** — exact signatures and
  fields for the gridding functions and `HealpixBinner`
