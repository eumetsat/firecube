# Parquet

This page is for plugin authors and operators whose product is a table. After it, you understand the Parquet output layout and why a Parquet target needs a fresh store for each run.

Parquet stores tabular data in a columnar format. Use it when the product is a
collection of rows rather than a multidimensional array.

<figure markdown="span">
  ![Firecube Parquet output layout showing batches, independent Parquet files, row groups, column chunks, and footer metadata.](../../assets/images/firecube-parquet-file-layout.svg){ width="820" }
  <figcaption markdown="span">Written batches are stored as independent Parquet parts below the dataset root. Column chunks keep tabular records efficient to scan and filter.</figcaption>
</figure>

The Firecube target is a Parquet dataset root, not one output file. It contains
independent part files. Parts for non-default groups use their own
subdirectories.

Readers should open the target as a Parquet dataset so the query engine can
combine the parts and select only the required columns.

## Write And Concurrency Model

Each group and batch writes its own part rather than appending to one shared
file. Pipeline workers can therefore prepare data and write distinct parts
concurrently. Non-default groups are separated below the dataset root so their
parts do not share paths.

This differs from sequential Zarr appends, where writes to one group must pass
through one writer. The tradeoff is that consumers must treat the Parquet target
as a dataset of parts and keep the table schema compatible across batches.

## Example: A Second Run On The Same Target

The example uses a plugin of the class `GenericParquetIngestor` that reads CSV files. It is the plugin of the [Parquet guide](../../guides/plugins/generic-parquet.md), registered as `csv_table`. Firecube does not install `csv_table`. Build and install the plugin from [the guide](../../guides/plugins/generic-parquet.md) before you run the commands. The source directory holds two CSV files with 4 rows in total. The first run writes into a fresh target:

```bash
firecube ingest csv_table \
  --input-data file:///data/products/csv \
  --input-filters '["*.csv"]' \
  --target file:///data/products/t.parquet \
  --product-name csv_table \
  --write-mode direct
```

The command exits with status 0. The target holds one part file, `part-csv_table_batch_0000.parquet`. A reader opens the target as a dataset and counts 4 rows.

The second run uses the same command. The target holds an earlier run, so the command exits with status 1 and prints:

```text
Error: Existing entries for product 'csv_table' (plugin=csv_table) detected. Rerun with --option resume_existing=true to continue, or --option force_reingest=true to overwrite. Use --option validate_zarr=true to inspect storage (may be slow).
```

The message offers two options. A Parquet target refuses both. With `--option resume_existing=true` or `--option force_reingest=true`, the command exits with status 1 and prints:

```text
Error: Parquet ingestion requires a fresh target with no previous runs. Resume and force-reingest are not supported for this template. Write to a new target.
```

!!! note "Limits"
    Firecube refuses a second run of a Parquet product while an earlier run is active. It also refuses a target that already holds data or an earlier run. This holds when `resume_existing` or `force_reingest` is set.

    The Parquet template gives a part no stable identity for the slice that it holds. Firecube therefore cannot replay or resume a run. A run needs a new target.

## Next Steps

- **Task:** [GenericParquetIngestor](../../guides/plugins/generic-parquet.md) shows how to implement a Parquet plugin.
- **Task:** [Sentinel-3 Fire Detections](../../showcase/sentinel3-fire-detections.ipynb) creates a plugin and explores its Parquet output in a notebook.
- **Next concept:** [Parallelism](../parallelism.md) explains independent part-file writes.
- **Next concept:** [Output Formats](index.md) compares the formats by product shape.
