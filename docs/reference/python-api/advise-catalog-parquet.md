# Python API: Advise, Catalog And Parquet

This page holds the advise, catalog and parquet command families and their result types.

## Advise

The family `Product.advise` holds the advice commands.

::: firecube.ProductAdvise
    options:
      filters: ["!^_"]

::: firecube.BatchSizeAdvice

::: firecube.ComplianceReport

::: firecube.ComplianceFinding

## Catalog

The family `Product.catalog` holds the catalog commands.

::: firecube.ProductCatalog
    options:
      filters: ["!^_"]

## Parquet

The family `Product.parquet` holds the Parquet commands.

::: firecube.ProductParquet
    options:
      filters: ["!^_"]

::: firecube.ParquetValidation

::: firecube.ParquetFileIssue

::: firecube.ParquetConsolidation
