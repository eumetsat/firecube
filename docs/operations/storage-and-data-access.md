# Storage And Data Access

This page is for operators who must get data into a product or reach a product in storage. After it, you know which page to open for your source, your storage and your door, the command line or Python.

## Choose A Page

| You want to | Open |
|---|---|
| Reach an S3 or S3-compatible product from the CLI or from Python | [Configure S3 Access](s3-access.md) |
| Ingest from a Python script | [Ingest A Product From Python](ingest-from-python.md) |
| Archive a product and restore the archive from a script | [Archive And Restore From Python](archive/archive-from-python.md) |
| Ingest the granules of a STAC collection | [Ingest From A STAC API](ingest-from-a-stac-api.md) |
| Publish an Intake catalog for a finished product | [Create An Intake Catalog](intake-catalog.md) |
| Set up the storage for `--all-products` | [Delete Records And Data](chunk-manager/delete-data-and-records.md#preflight) |

## Source URI Kinds

Each value of `--input-data` is a `file://`, `s3://` or `stac://` URI. A `stac://` URI names one collection of a STAC API. The commands `firecube ingest`, `firecube zarr preallocate` and `firecube zarr slots` accept all three kinds.

A library caller can pass a local path as a source instead of a `file://` URI. For the files that discovery selects, see [Discover Source Data](../guides/plugins/source-discovery.md).

## Several Sources

Repeat `--input-data` to read several sources in one run. The kinds can mix.

| Rule | Behaviour |
|---|---|
| Kinds | Each value is a `file://`, `s3://` or `stac://` URI. |
| `--stac-search` | The filter applies to every `stac://` source. |
| The same STAC asset | Firecube ingests it once. The first source wins. |
| Identity of a STAC asset | The collection, the item id and the asset key must all match. |
| The same href from a file tree and from STAC | Firecube does not merge them. |
| Order | The order of the sources does not change the order of the granules. |

## The Two Doors

The command line and Python read their storage settings from different places. The CLI reads `FIRECUBE_*` variables and `config.toml`. The Python door `firecube.open_product` reads neither. See [The Python Door Reads No Environment](../concepts/configuration.md#the-python-door-reads-no-environment).

## Next Steps

- **Concept:** [Configuration Model](../concepts/configuration.md). Which input belongs on the command line, in the environment or in the config file.
- **Concept:** [Product Storage](../concepts/storage.md). Where Firecube writes a product, and how to choose a driver and a write mode.
- **Task:** [Operations Overview](index.md). Every operations page.
