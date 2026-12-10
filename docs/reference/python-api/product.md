# Python API: Product

`Product` has one method family for each command group: `advise`, `archive`, `catalog`, `chunks`, `parquet`, `release`, `snapshot` and `zarr`. It also has `adopt`, `ingest`, `records`, `identity` and `label`. Each family has its own page, listed on the [overview](../python-api.md#pages).

::: firecube.Product
    options:
      members:
        - identity
        - label
        - records
        - archive
        - release
        - snapshot
        - zarr
        - chunks
        - advise
        - catalog
        - parquet
        - ingest
        - adopt

The property `Product.identity` returns a `ProductIdentity`.

::: firecube.ProductIdentity
