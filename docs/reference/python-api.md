# Python API

The module `firecube` is the Python door to a product, for scripts and pipelines. Open a product with `firecube.open_product` as a context manager, which yields a `firecube.Product`. The Firecube-specific errors that a call raises come from `firecube.errors`, listed on the [Errors](errors.md) page. Built-in exceptions such as `ValueError` stay built-ins.

## Opening a Product

::: firecube.open_product

::: firecube.StorageUri

::: firecube.StorageDriverConfig

::: firecube.__version__

## Listing Products

The function `firecube.list_products` and its result type `ProductLocation` follow.

::: firecube.list_products

::: firecube.ProductLocation

## Pages

The reference has one page for each part of the interface.

| Page | Holds |
| --- | --- |
| [Product](python-api/product.md) | The class `firecube.Product` and its identity type. |
| [Archive](python-api/archive.md) | The archive commands and the restore function. |
| [Release](python-api/release.md) | The release commands and their result types. |
| [Snapshot](python-api/snapshot.md) | The snapshot commands and their result types. |
| [Zarr](python-api/zarr.md) | The Zarr maintenance commands, with the rechunk, layout, preallocate, slots and multires types. |
| [Zarr Metadata And Index](python-api/zarr-metadata-and-index.md) | The metadata and index families of `Product.zarr`. |
| [Chunks](python-api/chunks.md) | The chunk commands, with the run, claim and checkpoint families. |
| [Records](python-api/records.md) | The read view of the control-plane records. |
| [Advise, Catalog And Parquet](python-api/advise-catalog-parquet.md) | The advise, catalog and parquet commands. |
| [Adopt And Ingest](python-api/adopt-and-ingest.md) | The adopt and ingest commands. |
| [Constants](python-api/constants.md) | The constants of the layout types and of the sealing markers. |

## Commands Without A Counterpart

Each command in the list calls no `firecube.Product` method and no `product.records` method. A Python tab for such a command does not exist.

- `archive info`
- `archive list`
- `archive validate`
- `completion`
- `plugins create`
- `plugins describe`
- `plugins explain`
- `plugins install`
- `plugins list`
- `plugins uninstall`
- `zarr compare`
- `zarr metadata revisions`

Two listed commands have a function without a `Product` method. The command `zarr compare` has `compare_zarr_stores` from `firecube.plugin_sdk`, described in [Core Utilities](core-utilities.md). The command `zarr metadata revisions` has `load_zarr_metadata_revisions`.

## See Also

- [Plugin SDK](plugin-sdk.md)
- [Core Utilities](core-utilities.md)
- [CLI Reference](cli.md)
- [Errors](errors.md)
- [`ManifestError`](exceptions.md#firecube.plugin_sdk.ManifestError)
- [Storage Drivers](storage-drivers.md)
