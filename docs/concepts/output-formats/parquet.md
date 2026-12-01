# Parquet

This page is for plugin authors and operators whose product is a table. After it, you understand the Parquet output layout and why a Parquet target needs a fresh store for each run.

Parquet stores tabular data in a columnar format. Use it when the product is a
collection of rows rather than a multidimensional array.

<figure markdown="span">
  ![Firecube Parquet output layout showing batches, independent Parquet files, row groups, column chunks, and footer metadata.](../../assets/images/firecube-parquet-file-layout.svg){ width="820" }
  <figcaption markdown="span">Written batches are stored as independent Parquet parts below the dataset root.</figcaption>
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

Firecube refuses a second run of a Parquet product while an earlier run is active. It also refuses a target that already holds data or an earlier run. This holds when `resume_existing` or `force_reingest` is set.

The Parquet template gives a part no stable identity for the slice that it holds. Firecube therefore cannot replay or resume a run. A run needs a new target.

This differs from sequential Zarr appends, where writes to one group must pass
through one writer. The tradeoff is that consumers must treat the Parquet target
as a dataset of parts and keep the table schema compatible across batches.

For plugin implementation, see
[GenericParquetIngestor](../../guides/plugins/generic-parquet.md).

## Next Steps

- **[GenericParquetIngestor](../../guides/plugins/generic-parquet.md)** — implement a Parquet plugin
- **[Parallelism](../parallelism.md)** — understand independent part-file writes
- **[Sentinel-3 Fire Detections](../../showcase/sentinel3-fire-detections.ipynb)** — create a plugin and explore its Parquet output in a notebook
