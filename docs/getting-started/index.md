# Quickstart Overview

This quickstart walks you through installing Firecube, installing the example
`firecube-quickstart-plugin`, generating NetCDF source files, and writing one
Zarr product to local storage.

Firecube provides the ingestion engine. A plugin provides the dataset-specific
code that discovers, reads, and converts source files.

## Before You Start

You need:

- `Python 3.12+`, `uv`, and `git` installed

The installation step creates a working directory with a `.venv` and installs
Firecube from PyPI. Activate `.venv` and keep that environment active for
the remaining commands.

## Quickstart Path

1. **[Installation](install.md)**: Create `.venv`, install Firecube from
   PyPI, and verify the CLI.
2. **[Install The Example Plugin](learn/install-the-example-plugin.md)**: Clone and install the
   `firecube-quickstart-plugin` example.
3. **[Prepare Source Data](learn/prepare-source-data.md)**: Generate four deterministic
   NetCDF files for the example ingestion.
4. **[Run Ingestion](learn/run-an-ingest.md)**: Write one local Zarr product and open it
   with `xarray`.

## Next Steps

- **[Installation](install.md)**: create and activate the environment, install Firecube, and
  verify the Firecube CLI.
- **[Try It In A Notebook](try-it-in-a-notebook.ipynb)**: run the three learning pages in
  one notebook.
  <a class="md-button notebook-download" href="try-it-in-a-notebook/try-it-in-a-notebook.ipynb" download><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v3h14v-3H5z"/></svg>Download notebook (CLI)</a>
- **[Try It From Python API](try-it-from-python-api.ipynb)**: run the same path from Python.
  <a class="md-button notebook-download" href="try-it-from-python-api/try-it-from-python-api.ipynb" download><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v3h14v-3H5z"/></svg>Download notebook (Python API)</a>
- **[Run In Production](../operations/run-in-production.md)**
- **[Plugin Registry](../plugin-registry/index.md)**
- **[Plugin Development](../guides/plugins/index.md)**
