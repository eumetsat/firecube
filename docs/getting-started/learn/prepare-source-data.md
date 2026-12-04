# Prepare Source Data

Firecube expects you to provide source datasets. In normal use, these files
may come from a data provider, an existing local source, or object storage.
You are responsible for staging source files that match what your installed
plugin accepts. Pass the `file://` URI of their directory, or their `s3://`
prefix, to `--input-data`. The installed plugin decides which formats,
filenames, and dataset structure it accepts. Nothing about that is generic.

The `quickstart_plugin` plugin from the previous page expects time-indexed
NetCDF files. It ships a script that generates four matching example files, so
this quickstart does not require you to source real data.

## Create The Example Files

Run this command from `firecube-quickstart/`:

```bash
python firecube-quickstart-plugin/scripts/generate_sample_data.py
```

## Verify The Source Data

List the generated files:

```bash
ls sample_data
```

Expected output:

```text
sample01.nc  sample02.nc  sample03.nc  sample04.nc
```

Each file contains one timestamp of `temperature_c` and `humidity_pct` on the
same 2 by 3 latitude-longitude grid. The ingestion command passes the `file://`
URI of their parent directory to the plugin.

## Next Steps

- **[Run Ingestion](run-an-ingest.md)**: convert the four NetCDF files into one
  local Zarr product and inspect it.

Run the three learning pages in a notebook:
<a class="md-button notebook-download" href="../../try-it-in-a-notebook/try-it-in-a-notebook.ipynb" download><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v3h14v-3H5z"/></svg>Download notebook (CLI)</a>
<a class="md-button notebook-download" href="../../try-it-from-python-api/try-it-from-python-api.ipynb" download><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v3h14v-3H5z"/></svg>Download notebook (Python API)</a>
