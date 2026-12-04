# Run Ingestion

Run the installed plugin once to write a local Zarr product, then open it to
confirm the data cube looks the way you expect.

## Prerequisites

- Firecube is installed in the quickstart `.venv`, and that environment is active.
- The `quickstart_plugin` plugin from
  [Install The Example Plugin](install-the-example-plugin.md) is installed.
- The four files from [Prepare Source Data](prepare-source-data.md) exist under
  `sample_data/`.
- Commands run from the `firecube-quickstart/` directory.

## Run The Ingestion

```bash
firecube ingest quickstart_plugin \
  --input-data "file://${PWD}/sample_data" \
  --target "file://${PWD}/sample_data/quickstart_plugin_out.zarr" \
  --product-name quickstart_plugin \
  --storage-type local \
  --storage-driver fsspec \
  --write-mode staged
```

The final summary should identify the selected plugin, the `quickstart_plugin`
product, four processed files, and the local `stored_at` path.

## Verify The Run

Confirm that the Zarr directory exists:

```bash
test -d sample_data/quickstart_plugin_out.zarr && echo "Zarr product created"
```

Expected output:

```text
Zarr product created
```

Inspect the product's control-plane records using the full product URI:

```bash
firecube chunks list \
  --target "file://${PWD}/sample_data/quickstart_plugin_out.zarr"
```

The result should contain at least one `span` record for the completed run.
These are logical Firecube records, not physical Zarr array chunks.

## Open And Inspect The Cube

Firecube writes the plugin's data into a `default` group inside the Zarr
store:

```bash
python - <<'PY'
import xarray as xr

ds = xr.open_zarr(
    "sample_data/quickstart_plugin_out.zarr",
    group="default",
    consolidated=False,
)
print(ds)
print(ds["temperature_c"].isel(latitude=0, longitude=0).values.tolist())
PY
```

Expected output includes:

```text
Dimensions:  (timestamp: 4, latitude: 2, longitude: 3)
[19.4, 22.8, 27.3, 24.1]
```

The `timestamp` dimension has length 4, `latitude` has length 2, and
`longitude` has length 3. The four temperature values keep the timestamp order
defined in the source files. The result also contains `humidity_pct` and
Firecube's timestamp-state array.

This completes the quickstart: you installed Firecube, installed a plugin,
staged source data, and produced a Zarr cube you can open with `xarray`.

## Next Steps

- **[Showcase](../../showcase/index.md)**: explore ingestion workflows in notebooks.
- **[Configure S3 Access](../../operations/s3-access.md)**: repeat this workflow
  against S3 or an S3-compatible service.
- **[Storage Drivers](../../reference/storage-drivers.md)**: choose a different
  storage backend for the product.
- **[Create An Intake Catalog](../../operations/intake-catalog.md)**: make this
  product discoverable through Intake.
- **[Plugin Development](../../guides/plugins/index.md)**: build a plugin for
  your own dataset.
- **[Operations](../../operations/index.md)**: inspect, recover, archive, or
  manage completed products.

Run the three learning pages in a notebook:
<a class="md-button notebook-download" href="../../try-it-in-a-notebook/try-it-in-a-notebook.ipynb" download><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v3h14v-3H5z"/></svg>Download notebook (CLI)</a>
<a class="md-button notebook-download" href="../../try-it-from-python-api/try-it-from-python-api.ipynb" download><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v3h14v-3H5z"/></svg>Download notebook (Python API)</a>
