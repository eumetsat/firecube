# Append Datasets With A Calendar

This guide is for a plugin author whose `GenericZarrIngestor` plugin reads data on a CF calendar other than the Gregorian one. After it, the plugin appends two batches of daily files on the `360_day` calendar, and the store keeps the calendar.

## Prerequisites

Build the plugin of [Append Datasets To Zarr](generic-zarr.md) first. Install it as in [Install Your Plugin](install-a-plugin.md). The environment needs `xarray`, `cftime` and `h5netcdf`.

A `DirectZarrIngestor` plugin declares its calendar on the time axis. For that class, read [Declare A Calendar](declare-a-calendar.md).

## Read The Files On The Calendar

A `GenericZarrIngestor` plugin declares no calendar. Build the `xarray.Dataset` with a calendar-aware time coordinate. Xarray then writes the `units` and `calendar` attributes on append.

Firecube decodes these attributes when it orders and deduplicates appends. It does this in both write modes.

Only the body of `read_dataset` changes. Open each file with the option `use_cftime=True`:

```python
def read_dataset(path: Path) -> xr.Dataset:
    """Read one source item with calendar-aware time values."""
    with xr.open_dataset(path, decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as dataset:
        return dataset.load()
```

If the plugin builds the dataset itself, use `xr.date_range(..., calendar="360_day", use_cftime=True)` for the time coordinate.

## Create The Input Files

Create two batches of five daily files. The first batch starts on 2049-01-01. The second batch starts on 2049-01-06:

```python
from pathlib import Path

import numpy as np
import xarray as xr

days = xr.date_range("2049-01-01", periods=10, freq="1D", calendar="360_day", use_cftime=True)
for number, day in enumerate(days):
    folder = Path("first-batch" if number < 5 else "second-batch")
    folder.mkdir(exist_ok=True)
    daily = xr.Dataset(
        {"value": ("time", np.array([number], dtype=np.float32))},
        coords={"time": [day]},
    )
    daily.to_netcdf(folder / f"day_{number:03d}.nc", engine="h5netcdf")
```

## Ingest The Batches

Both guides register the name `my_plugin`. Do not register two plugins with the same ID. If the project holds the plugin of [Declare A Calendar](declare-a-calendar.md), replace its `ingestor.py` with the plugin of [Append Datasets To Zarr](generic-zarr.md). Then install the project again.

Ingest the first batch:

```bash
firecube ingest my_plugin \
  --input-data "file://$PWD/first-batch" \
  --target file:///tmp/my_plugin_out.zarr \
  --product-name my_plugin \
  --write-mode direct
```

Firecube refuses a second run into the same store unless you opt in. Add `--option resume_existing=true` to append the new timestamps:

```bash
firecube ingest my_plugin \
  --input-data "file://$PWD/second-batch" \
  --target file:///tmp/my_plugin_out.zarr \
  --product-name my_plugin \
  --write-mode direct \
  --option resume_existing=true
```

## Verify

Verify that both batches landed and the calendar survived:

```bash
python -c "
import xarray as xr
ds = xr.open_zarr('/tmp/my_plugin_out.zarr', group='default', consolidated=False)
print(ds.sizes['time'], ds['time'].encoding['units'], ds['time'].encoding['calendar'])
print(ds['time'].values[[0, -1]])
"
```

The expected output for ten daily files, five in each run, is:

```text
10 days since 2049-01-01 360_day
[cftime.Datetime360Day(2049, 1, 1, 0, 0, 0, 0, has_year_zero=True)
 cftime.Datetime360Day(2049, 1, 10, 0, 0, 0, 0, has_year_zero=True)]
```

Compare the calendar, the count and the two dates with this output. Xarray chooses the text of `units`.

## Common Mistakes

| Mistake | Fix |
|---|---|
| Appending a Gregorian batch to a `360_day` store | Build the batch on the calendar of the store. Firecube records the run as failed and appends nothing. |
| Opening the files without `use_cftime=True` | Open them with `CFDatetimeCoder(use_cftime=True)`, so each value carries its calendar. |
| Running a second batch without `resume_existing` | Add `--option resume_existing=true`. |
| Registering two plugins as `my_plugin` | Keep one `ingestor.py` in the project. |

## Next Steps

- **[Append Datasets To Zarr](generic-zarr.md)**: the plugin that this page changes
- **[Declare A Calendar](declare-a-calendar.md)**: declare the calendar on a `DirectZarrIngestor` axis
