# Parquet

Plugin authors and operators whose product is a table learn here the Parquet output layout. After this page, you can say why each Parquet run needs a fresh target.

Parquet stores tabular data in a columnar format. Use it when the product is a collection of rows and not a multidimensional array.

<figure markdown="span">
  ![A Parquet plugin turns each source batch into one table. Firecube writes each table as an independent Parquet part file with row groups and footer metadata.](../../assets/images/firecube-parquet-file-layout-light.svg#only-light){ width="820" }
  ![A Parquet plugin turns each source batch into one table. Firecube writes each table as an independent Parquet part file with row groups and footer metadata.](../../assets/images/firecube-parquet-file-layout-dark.svg#only-dark){ width="820" }
  <figcaption markdown="span">Each batch is stored as an independent Parquet part below the dataset root. Column chunks keep records efficient to scan and filter.</figcaption>
</figure>

## The Dataset Root And Its Parts

The Firecube target is a Parquet dataset root, not one output file. The root holds independent part files. Parts for non-default groups use their own subdirectories.

Readers open the target as a Parquet dataset. The query engine then combines the parts and selects only the columns that it needs.

## The Write Model

Each group and batch writes its own part. Firecube never appends to one shared file. Pipeline workers therefore prepare data and write distinct parts at the same time.

Non-default groups sit in separate subdirectories, so their parts never share a path. Firecube refuses a duplicate part path.

A part appears whole or not at all. A failed write leaves no file. The part is held twice in memory while Firecube writes it.

Firecube never replaces an existing part. If a part exists at the path, the batch fails. A plugin that overrides [`write_parquet`][firecube.plugin_sdk.GenericParquetIngestor.write_parquet] writes to a private staging path. Firecube then publishes that file in the same way.

The option `parquet_row_group_size` sets the row groups of each part. Firecube has no option `parquet_partition_by`. A command line or a config file that names it exits with code 2. The `options=` argument of the Python API raises a [`ConfigurationError`][firecube.errors.ConfigurationError].

Sequential Zarr appends differ. Writes to one Zarr group pass through one writer. See [Write Domains](../parallel-writes/write-domains.md). The trade-off is that consumers treat the target as a dataset of parts. They must also keep the table schema compatible across batches.

## A Fresh Target For Each Run

A Parquet target accepts one run. A part has no stable identity for the slice that it holds. Firecube therefore cannot replay a slice, and it cannot resume a run.

A second run on the same target ends with this error. The error also appears when the run sets `resume_existing` or `force_reingest`:

```text
Error: Parquet ingestion requires a fresh target with no previous runs. Resume and force-reingest are not supported for this template. Write to a new target.
```

A run holds the claim on its product from the first write until Firecube records the end of the run. A second run cannot start inside that time. [Re-Running A Product](zarr/rerun.md) states what each plugin class does with a second run.

A failed run leaves the parts that it wrote. The recovery text of the run tells you to ingest into a fresh target. Delete the parts of the failed run when you do not need them.

## Commands On A Parquet Product

Two commands act on a finished Parquet product. Each reads the product as a directory of parts.

[`ProductParquet.validate`][firecube.ProductParquet.validate] reads the footer of every `.parquet` file below the product root. It reports each file whose footer does not parse. A listing that fails is an error.

[`ProductParquet.consolidate`][firecube.ProductParquet.consolidate] merges the parts into one file. It reads every `.parquet` file below the product root, subdirectories of groups included, in sorted order. The output must be local. A remote output is refused. The output carries the metadata key `firecube.consolidation`. An `--output` that names a part of the product is refused.

A third method refuses a Parquet product. [`ProductChunks.delete_span`][firecube.ProductChunks.delete_span] refuses a product that is open as `parquet`.

!!! note "Limits"
    Firecube refuses a target that already holds data or an earlier run. This holds for every run state, a failed or damaged run included. After a failed run, write to a new target and keep the old one for inspection.

## What's Next

- **Task:** [Write Tables To Parquet](../../guides/plugins/generic-parquet.md) shows how to implement a Parquet plugin.
- **Task:** [Sentinel-3 Fire Detections](../../showcase/sentinel3-fire-detections.ipynb) creates a plugin and explores its Parquet output in a notebook.
- **Next concept:** [Write Domains](../parallel-writes/write-domains.md) explains why independent part files write at the same time.
- **Next concept:** [Re-Running A Product](zarr/rerun.md) states what resume and force do for each plugin class.
- **Reference:** [CLI Reference](../../reference/cli.md) lists `firecube parquet validate` and `firecube parquet consolidate`.
